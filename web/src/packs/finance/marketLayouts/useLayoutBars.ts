import { useCallback, useEffect, useLayoutEffect, useMemo, useRef } from 'react';
import { queryOptions, useInfiniteQuery, useQueries, useQueryClient, type UseQueryResult } from '@tanstack/react-query';
import {
  dedupeMergeByTime, DELTA_POLL_CADENCE_MS,
  fetchStockData, isIndexFamilySpelling, onUSTradeCalendar, onUTCTradeCalendar,
  rangeBeforeOldest, resolveDisplayCurrency, SCROLL_CHUNK_DAYS, symbolTradeDateOfChartSec, timezoneForSymbol, type DisplayCurrency,
} from '@/lib/bars';
import type { ChartBar } from '@/lib/bars/marketProtocol';
import { basisOf, fillBasis, isRebuilt, type SeriesBasis } from '@/lib/bars/seriesBasis';
import { dateStrInTz } from '@/lib/utils';
import { quoteKey, quoteQueryOptions, type QuoteRow } from '@/lib/quotes';
import { dailyCandle, dailySource, type DailySource, type PreviousCandle } from '@/lib/bars/dailyCandle';
import type { UseMarketDataWSReturn } from '@/pages/MarketView/hooks/useMarketDataWS';
import { chartHistory } from './queryKeys';
import type { Layout } from './model.mjs';

export type LayoutFeed = Pick<UseMarketDataWSReturn, 'prices' | 'subscribe' | 'unsubscribe'>;
interface DailyHistory {
  bars: ChartBar[];
  source: DailySource;
  display: DisplayCurrency;
  basis: SeriesBasis;
}

function dailyHistory(symbol: string, days: number) {
  const cadence = DELTA_POLL_CADENCE_MS['1day'];
  return queryOptions({
    queryKey: chartHistory.daily(symbol, days),
    queryFn: async ({ signal, client, queryKey }): Promise<DailyHistory> => {
      const tz = onUTCTradeCalendar(symbol) ? 'UTC' : timezoneForSymbol(symbol);
      const now = Date.now();
      const previous = client.getQueryData<DailyHistory>(queryKey);
      const existing = previous?.bars;
      const last = existing?.at(-1);
      // Include the forming session and any sessions missed during suspend.
      const load = (from: string) => fetchStockData(symbol, '1day', from, dateStrInTz(now, tz), { signal });
      const start = dateStrInTz(now - days * 86400000, tz);
      let result = await load(last ? rangeBeforeOldest(last.time, 1, tz).fromStr : start);
      const served = basisOf(result.meta ?? {});
      const rebuilt = previous && isRebuilt(previous.basis, served);
      if (rebuilt) result = await load(start);
      if (result.error || ((!last || rebuilt) && !result.data.length)) throw new Error(symbol);
      const basis = fillBasis(basisOf(result.meta ?? {}), fillBasis(served, previous?.basis ?? {}));
      const bars = existing && !rebuilt ? dedupeMergeByTime(existing, result.data).merged : result.data;
      const source = dailySource(rebuilt ? undefined : previous?.source, bars.at(-1)!,
        result.meta?.marketPhase ?? previous?.source.phase ?? null, now);
      const display = resolveDisplayCurrency(symbol, {
        currency: result.meta?.currency ?? previous?.display.code ?? undefined,
        displayDecimals: result.meta?.displayDecimals ?? previous?.display.decimals,
      });
      return { bars, basis, source, display };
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

async function fetchOlder(symbols: string[], bases: SeriesBasis[], before: number, signal: AbortSignal) {
  const rows = await Promise.all(symbols.map(async (symbol, i) => {
    // The cursor can belong to another venue later on the same day.
    // Overlap the request by a date and cut it at the exact chart time.
    const toStr = onUTCTradeCalendar(symbol)
      ? dateStrInTz((before + 86400) * 1000, 'UTC')
      : symbolTradeDateOfChartSec(before, symbol);
    const { fromStr } = rangeBeforeOldest(before, SCROLL_CHUNK_DAYS['1day'], timezoneForSymbol(symbol));
    const result = await fetchStockData(symbol, '1day', fromStr, toStr, { signal });
    // Each dated cache key has its own revision. The live revision still
    // invalidates cached pages, but only the adjustment basis spans keys.
    const { priceTreatment } = bases[i];
    if (result.error || isRebuilt({ priceTreatment }, result.meta ?? {})) throw new Error(symbol);
    return [symbol, result.data.filter(bar => bar.time < before)] as const;
  }));
  return timeline(Object.fromEntries(rows));
}

export function useLayoutBars(layout: Layout, symbol: string, feed?: LayoutFeed, windows?: [string, string][]) {
  const symbols = useMemo(() => [...new Set(layout.panes.flatMap(pane => [
    pane.symbol === '$symbol' ? symbol : pane.symbol, ...(pane.benchmark ? [pane.benchmark] : []),
  ]))], [layout, symbol]);
  // Both hosts already subscribe the header ticker. Snapshot renders have
  // no feed, and never subscribe or request quotes.
  const { subscribe, unsubscribe, prices } = feed ?? {};
  const pins = symbols.filter(s => s !== symbol && onUSTradeCalendar(s)).join(',');
  useEffect(() => {
    if (!pins || !subscribe || !unsubscribe) return;
    const extra = pins.split(',');
    subscribe(extra);
    return () => unsubscribe(extra);
  }, [pins, subscribe, unsubscribe]);
  const combine = useCallback((results: UseQueryResult<DailyHistory>[]) => {
    const failed = results.findIndex(r => r.isError && !r.data);
    const recent = results.every(r => r.data || r.isError)
      ? timeline(
        Object.fromEntries(results.map((r, i) => [symbols[i], r.data?.bars ?? []])),
        Object.fromEntries(results.map((r, i) => [symbols[i], r.data?.display ?? resolveDisplayCurrency(symbols[i])])),
      ) : null;
    const sources = results.map(({ data }) => data?.source);
    const bases = results.map(({ data }) => data?.basis ?? {});
    return { recent, sources, bases, error: symbols[failed], stale: results.some(r => r.isError),
      checked: Math.min(...results.map(r => r.dataUpdatedAt)) };
  }, [symbols]);
  const extra = Math.max(...layout.panes.flatMap(p => [p.period ?? 0, ...p.ma ?? []]));
  // Replay can start years before the initial page. Request the earliest
  // visible pane plus warmup in one fetch, without waiting for scroll events.
  const replayDays = windows?.map(([from]) => Math.ceil((Date.now() - Date.parse(from.slice(0, 10))) / 86400000))
    .filter(Number.isFinite) ?? [];
  const days = Math.max(layout.panels ? 7 * 366 : 550, Math.ceil((layout.sessions + extra) * 1.6),
    Math.max(0, ...replayDays) + Math.ceil(extra * 1.6) + 7);
  const { recent, sources, bases, error, checked, stale } = useQueries({
    queries: symbols.map(s => dailyHistory(s, days)),
    combine,
  });
  // Historical pages are immutable during navigation. Keep them out of the
  // polling query, and stop at the first page with no trading dates.
  const before = recent?.dates[0] ?? 0;
  const older = useInfiniteQuery({
    queryKey: chartHistory.older(symbols, before, bases),
    initialPageParam: before,
    queryFn: ({ pageParam, signal }) => fetchOlder(symbols, bases, pageParam, signal),
    getNextPageParam: page => page.dates[0],
    enabled: false,
    retry: false,
  });
  const base = useMemo(() => {
    if (!recent || !older.data) return recent;
    const pages = [...older.data.pages].reverse().concat(recent);
    return {
      display: recent.display,
      dates: pages.flatMap(page => page.dates),
      data: Object.fromEntries(symbols.map(s => [s, pages.flatMap(page => page.data[s])])),
    };
  }, [recent, older.data, symbols]);
  // Combine reuses the unchanged symbol arrays. A benchmark print should
  // recompute relative studies without rerunning the ticker's drawing worker.
  const client = useQueryClient();
  const previous = useRef(new Map<string, PreviousCandle>());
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
      }, previous.current.get(s));
      if (bar.close !== head.close || bar.high !== head.high || bar.low !== head.low || bar.volume !== head.volume) {
        data[s] = [...bars.slice(0, -1), bar];
      }
    });
    return { ...base, data };
  }, [base, sources, prices, symbols]);
  const history = useQueries({
    queries: feed ? symbols.map(s => {
      const isIndex = isIndexFamilySpelling(s);
      return {
        ...quoteQueryOptions(client, quoteKey(s, isIndex), { isIndex }),
        refetchInterval: DELTA_POLL_CADENCE_MS['1day'],
      };
    }) : [],
    combine: fold,
  });
  useLayoutEffect(() => {
    const candles = previous.current;
    candles.clear();
    symbols.forEach((s, i) => {
      const bar = history?.data[s]?.at(-1);
      const source = sources[i];
      if (bar && source) candles.set(s, { bar, source });
    });
  }, [history, symbols, sources]);
  const native = layout.panels ? history?.data[symbol] : undefined;
  const start = recent?.data[symbol]?.[0]?.time;
  const panelBars = useMemo(() => start == null ? undefined : native?.filter(bar => bar.time >= start), [native, start]);
  return {
    history, error, checked, stale, panelBars,
    prepended: (history?.dates.length ?? 0) - (recent?.dates.length ?? 0),
    loadOlder: older.fetchNextPage, loadingOlder: older.isFetching, olderFailed: older.isError,
    hasOlder: !!before && (!older.data || older.hasNextPage),
  };
}
