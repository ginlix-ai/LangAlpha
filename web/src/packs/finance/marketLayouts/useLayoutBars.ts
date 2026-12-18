import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type RefObject } from 'react';
import { queryOptions, useInfiniteQuery, useQueries, useQueryClient, type UseQueryResult } from '@tanstack/react-query';
import {
  INTERVAL_LABEL, BARS_PER_DAY, dedupeMergeByTime, DELTA_POLL_CADENCE_MS, fetchBarsDelta,
  INITIAL_LOAD_DAYS, INTERVAL_SECONDS, symbolTradeDate,
  fetchStockData, isIndexFamilySpelling, onUTCTradeCalendar,
  rangeBeforeOldest, resolveDisplayCurrency, timezoneForSymbol, type DisplayCurrency,
} from '@/lib/bars';
import type { BarFeed } from '@/pages/MarketView/hooks/useQuoteSourceLines';
import type { Freshness } from '@/types/market';
import type { ChartBar } from '@/lib/bars/marketProtocol';
import { basisOf, fillBasis, type SeriesBasis } from '@/lib/bars/seriesBasis';
import { projectIntraday, type LiveProjection } from '@/lib/bars/formingBar';
import { barRequestDate, fetchEarlierBars, fetchInitialBars, HistoryBasisChanged, historyPageDays, nextBarsCursor } from '@/lib/bars/chartDataLoaders';
import { dateStrInTz } from '@/lib/utils';
import { quoteKey, quoteQueryOptions, type QuoteRow } from '@/lib/quotes';
import { dailyCandle, dailySource, type DailySource, type PreviousCandle } from '@/lib/bars/dailyCandle';
import type { UseMarketDataWSReturn } from '@/pages/MarketView/hooks/useMarketDataWS';
import { chartHistory } from './queryKeys';
import type { ResolvedLayout, IntervalGroup } from './resolveLayout';

export type LayoutFeed = Pick<UseMarketDataWSReturn, 'prices' | 'subscribe' | 'unsubscribe'>;
interface History {
  bars: ChartBar[];
  source?: DailySource;
  freshness?: Freshness | null;
  watermark: number | null;
  checked: number;
  headChangedAt: number;
  display: DisplayCurrency;
  basis: SeriesBasis;
}

function barHistory(symbol: string, interval: string, days: number, chartTz?: string) {
  const cadence = DELTA_POLL_CADENCE_MS[interval];
  return queryOptions({
    queryKey: chartHistory.bars(symbol, interval, days, chartTz),
    queryFn: async ({ signal, client, queryKey }): Promise<History> => {
      const now = Date.now();
      const previous = client.getQueryData<History>(queryKey);
      const load = () => fetchInitialBars(symbol, interval, { signal, days, chartTz });
      // A series without a cursor still needs the forming bar on each refresh.
      const refresh = async (prev: History) => {
        if (!prev.watermark) {
          const last = prev.bars.at(-1)!;
          const tz = onUTCTradeCalendar(symbol) ? 'UTC' : timezoneForSymbol(symbol);
          const date = barRequestDate(symbol, last.time, chartTz);
          const { fromStr } = rangeBeforeOldest(Date.parse(date) / 1000, 1, 'UTC');
          const to = interval === '1day' || tz === 'UTC' ? dateStrInTz(now, tz) : symbolTradeDate(now, symbol);
          return fetchStockData(symbol, interval, fromStr, to, { signal, chartTz });
        }
        const delta = await fetchBarsDelta(symbol, interval, prev.watermark, { signal, chartTz });
        return { data: delta.bars, meta: delta.meta, error: undefined };
      };
      let result = await (previous ? refresh(previous) : load());
      const cursor = previous && nextBarsCursor(interval, previous, result.meta ?? {});
      if (cursor?.rebuilt) result = await load();
      const prior = cursor?.rebuilt ? undefined : previous;
      if (result.error || (!prior && !result.data.length)) throw new Error(symbol);
      const basis = fillBasis(basisOf(result.meta ?? {}), cursor?.basis ?? {});
      const watermark = prior ? cursor!.watermark : result.meta?.watermark ?? null;
      const bars = prior ? dedupeMergeByTime(prior.bars, result.data).merged : result.data;
      const head = bars.at(-1)!;
      const source = interval === '1day' ? dailySource(prior?.source, head,
        result.meta?.marketPhase ?? prior?.source?.phase ?? null, now) : undefined;
      const display = resolveDisplayCurrency(symbol, {
        currency: result.meta?.currency ?? previous?.display.code ?? undefined,
        displayDecimals: result.meta?.displayDecimals ?? previous?.display.decimals,
      });
      // A cached response confirms connectivity without correcting the live candle.
      const last = prior?.bars.at(-1);
      const headChangedAt = prior && last && last.time === head.time && last.open === head.open &&
        last.high === head.high && last.low === head.low && last.close === head.close && last.volume === head.volume
        ? prior.headChangedAt : now;
      // An empty delta may omit the measurement. Never carry it across a rebuild.
      const freshness = result.meta?.freshness ?? (result.data.length ? null : prior?.freshness);
      return { bars, basis, source, display, watermark, checked: now, headChangedAt, freshness };
    },
    staleTime: cadence,
    refetchInterval: cadence,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

// The axis is the union. A missing date leaves empty space on just that
// chart. Never discard observations in another instrument's price series.
export function timeline(data: Record<string, ChartBar[]>, display: Record<string, DisplayCurrency> = {}) {
  const dates = [...new Set(Object.values(data).flatMap(bars => bars.map(b => b.time)))].sort((a, b) => a - b);
  return { data, dates, display };
}

async function fetchOlder(symbols: string[], bases: SeriesBasis[], before: number, signal: AbortSignal, interval: string, chartTz?: string) {
  const read = async (since: number, end: number) => {
    const rows = await Promise.all(symbols.map(async (symbol, i) => {
      const result = await fetchEarlierBars(symbol, interval, end, { since },
        { signal, chartTz, priceTreatment: bases[i].priceTreatment });
      if (result.error) throw new Error(symbol);
      return [symbol, result.data] as const;
    }));
    return timeline(Object.fromEntries(rows));
  };
  // Only the whole axis can cross a gap. An individual probe could advance
  // the shared cursor past bars that another symbol has never requested.
  const days = historyPageDays(interval);
  const since = before - (days + 1) * 86400;
  const page = await read(since, before);
  if (page.dates.length || interval === '1day' || signal.aborted) return page;
  return read(since - (Math.max(days, 7) + 1) * 86400, since);
}

export type FeedListener = (feeds?: BarFeed[]) => void;
interface Projections {
  intraday: Map<string, LiveProjection>;
  daily: Map<string, PreviousCandle>;
}

export function usePaneBars({ groups, symbol, pins }: ResolvedLayout, feed?: LayoutFeed, onFeeds?: FeedListener) {
  // Both hosts already subscribe the header ticker. Snapshot renders have
  // no feed, and never subscribe or request quotes.
  const { subscribe, unsubscribe } = feed ?? {};
  const subscription = pins.join(',');
  useEffect(() => {
    if (!subscription || !subscribe || !unsubscribe) return;
    const extra = subscription.split(',');
    subscribe(extra);
    return () => unsubscribe(extra);
  }, [subscription, subscribe, unsubscribe]);
  // Hook positions can change as panes join or leave an interval. All
  // groups read the same last committed projection, keyed by feed.
  const projections = useRef<Projections>({ intraday: new Map(), daily: new Map() });
  // The schema allows four panes. Each group needs its own infinite query.
  const axes = [
    useAxisBars(groups[0], symbol, feed, projections),
    useAxisBars(groups[1], symbol, feed, projections),
    useAxisBars(groups[2], symbol, feed, projections),
    useAxisBars(groups[3], symbol, feed, projections),
  ];
  // Drop retired feeds only after all slots have read the previous commit.
  useLayoutEffect(() => {
    const { daily, intraday } = projections.current;
    const active = new Set(groups.flatMap(g => g.symbols.map(s => g.timeframe + ':' + s)));
    for (const s of daily.keys()) if (!active.has('1day:' + s)) daily.delete(s);
    for (const key of intraday.keys()) if (!active.has(key)) intraday.delete(key);
  }, [groups]);
  // Publish each symbol/interval just once, only when the query metadata
  // changes. Quote ticks and crosshair motion do not refresh the header.
  const [first, second, third, fourth] = axes.map(a => a.status);
  useLayoutEffect(() => {
    if (!onFeeds) return;
    const statuses = [first, second, third, fourth];
    onFeeds(groups.flatMap(({ timeframe }, i) => Object.entries(statuses[i]).map(([symbol, data]) =>
      ({ symbol, interval: INTERVAL_LABEL[timeframe], ...data }))));
    return () => onFeeds(undefined);
  }, [groups, first, second, third, fourth, onFeeds]);
  return groups.map((group, i) => ({ ...axes[i], ...group }));
}

const noSymbols: string[] = [];

function useAxisBars(group: IntervalGroup | undefined, symbol: string, feed: LayoutFeed | undefined,
  projections: RefObject<Projections>) {
  const symbols = group?.symbols ?? noSymbols;
  const prices = feed?.prices;
  const interval = group?.timeframe ?? '1day';
  const daily = interval === '1day';
  const chartTz = daily ? undefined : 'UTC';
  // Keep the live projection outside the polling cache. A tick should neither
  // reschedule the next reconcile nor mark a failed REST poll as successful.
  const combine = useCallback((results: UseQueryResult<History>[]) => {
    const failed = results.findIndex(r => r.isError && !r.data);
    const recent = results.every(r => r.data || r.isError)
      ? timeline(
        Object.fromEntries(results.map((r, i) => [symbols[i], r.data?.bars ?? []])),
        Object.fromEntries(results.map((r, i) => [symbols[i], r.data?.display ?? resolveDisplayCurrency(symbols[i])])),
      ) : null;
    const sources = results.map(({ data }) => data?.source);
    const bases = results.map(({ data }) => data?.basis ?? {});
    const seeds = results.map(r => r.data);
    const status = Object.fromEntries(results.map((r, i) =>
      [symbols[i], { freshness: r.data?.freshness, failed: r.isError }]));
    return { recent, sources, bases, seeds, status, error: symbols[failed], stale: results.some(r => r.isError), checked: Math.min(...seeds.map(s => s?.checked ?? 0)) };
  }, [symbols]);
  const extra = group?.warmup ?? 0;
  // Replay can start years before the initial page. Request the earliest
  // visible pane plus warmup in one fetch, without waiting for scroll events.
  const [openedAt] = useState(Date.now);
  const replayDays = group?.replayStarts.map(from => Math.ceil((openedAt - Date.parse(from.slice(0, 10))) / 86400000))
    .filter(Number.isFinite) ?? [];
  const daysFor = (n: number) => Math.ceil(n * 1.6 / BARS_PER_DAY[interval]);
  const replaySpan = replayDays.length ? Math.max(0, ...replayDays) + daysFor(extra) + 7 : 0;
  const days = Math.max(daily ? (group?.panels ? 7 * 366 : 550) : INITIAL_LOAD_DAYS[interval],
    daysFor((group?.sessions ?? 0) + extra), replaySpan);
  const { recent, sources, bases, seeds, status, error, checked, stale } = useQueries({
    queries: symbols.map(s => barHistory(s, interval, days, chartTz)),
    combine,
  });
  const client = useQueryClient();
  const projected = useMemo(() => {
    if (daily || !prices || !recent) return null;
    const next = new Map<string, LiveProjection>();
    const data = { ...recent.data };
    symbols.forEach((s, i) => {
      const seed = seeds[i];
      if (!seed) return;
      const row = projectIntraday(seed, projections.current.intraday.get(interval + ':' + s), prices.get(s), INTERVAL_SECONDS[interval]);
      if (!row) return;
      next.set(interval + ':' + s, row);
      data[s] = row.bars;
    });
    return { next, timeline: next.size ? timeline(data, recent.display) : recent };
  }, [daily, prices, recent, seeds, symbols, interval, projections]);
  const latest = projected?.timeline ?? recent;
  // Historical pages are immutable during navigation. Keep them out of the
  // polling query, and stop at the first page with no trading dates.
  const before = recent?.dates[0] ?? 0;
  const olderKey = chartHistory.older(symbols, interval, before, bases);
  const older = useInfiniteQuery({
    queryKey: olderKey,
    initialPageParam: before,
    queryFn: ({ pageParam, signal }) => fetchOlder(symbols, bases, pageParam, signal, interval, chartTz),
    getNextPageParam: page => page.dates[0],
    enabled: false,
    retry: false,
  });
  // An explicit retry refreshes the incompatible series first. Reset the
  // failed page too, even when the live route still has the same basis.
  const mismatch = older.error instanceof HistoryBasisChanged ? older.error : null;
  const retryBasis = async () => {
    if (!mismatch) return;
    await client.resetQueries({ queryKey: chartHistory.bars(mismatch.symbol, interval, days, chartTz), exact: true });
    await client.resetQueries({ queryKey: olderKey, exact: true });
  };
  const base = useMemo(() => {
    if (!latest || !older.data) return latest;
    const pages = [...older.data.pages].reverse().concat(latest);
    return {
      display: latest.display,
      dates: pages.flatMap(page => page.dates),
      data: Object.fromEntries(symbols.map(s => [s, pages.flatMap(page => page.data[s])])),
    };
  }, [latest, older.data, symbols]);
  // Combine reuses the unchanged symbol arrays. A benchmark print should
  // recompute relative studies without rerunning the ticker's drawing worker.
  const fold = useCallback((quotes: UseQueryResult<QuoteRow | null>[]) => {
    if (!base || !quotes.length) return base;
    const data = { ...base.data };
    quotes.forEach(({ data: quote }, i) => {
      const s = symbols[i];
      const bars = data[s];
      const head = bars.at(-1);
      if (!head || !sources[i]) return;
      const tick = prices?.get(s);
      const bar = dailyCandle(s, sources[i], quote, tick && {
        timestamp: tick.timestamp, receivedAt: tick.receivedAt, price: tick.price,
        high: tick.barData.high, low: tick.barData.low,
      }, projections.current.daily.get(s));
      if (bar.close !== head.close || bar.high !== head.high || bar.low !== head.low || bar.volume !== head.volume) {
        data[s] = [...bars.slice(0, -1), bar];
      }
    });
    return { ...base, data };
  }, [base, sources, prices, symbols, projections]);
  const history = useQueries({
    queries: feed && daily ? symbols.map(s => {
      const isIndex = isIndexFamilySpelling(s);
      return {
        ...quoteQueryOptions(client, quoteKey(s, isIndex), { isIndex }),
        refetchInterval: DELTA_POLL_CADENCE_MS['1day'],
      };
    }) : [],
    combine: fold,
  });
  useLayoutEffect(() => {
    if (!history || !prices) return;
    const cache = projections.current;
    symbols.forEach((s, i) => {
      if (daily) {
        const bar = history.data[s]?.at(-1);
        const source = sources[i];
        if (bar && source) cache.daily.set(s, { bar, source });
      } else {
        const key = interval + ':' + s;
        const row = projected?.next.get(key);
        if (row) cache.intraday.set(key, row);
        else cache.intraday.delete(key);
      }
    });
  }, [history, prices, projections, daily, interval, sources, projected, symbols]);
  const native = group?.panels ? history?.data[symbol] : undefined;
  const start = recent?.data[symbol]?.[0]?.time;
  const panelBars = useMemo(() => start == null ? undefined : native?.filter(bar => bar.time >= start), [native, start]);
  return {
    history, error, checked, stale, status, panelBars,
    prepended: (history?.dates.length ?? 0) - (latest?.dates.length ?? 0),
    loadOlder: mismatch ? retryBasis : older.fetchNextPage, loadingOlder: older.isFetching, olderFailed: older.isError,
    hasOlder: !!before && (!older.data || older.hasNextPage),
  };
}
