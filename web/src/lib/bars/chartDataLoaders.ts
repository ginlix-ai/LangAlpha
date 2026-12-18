/**
 * Shared chart data-loading primitives used by the MarketView `MarketChart`,
 * the dashboard `ChartWidget`/`MiniChartGridWidget`, and the `useLiveBars` hook.
 *
 * These are small, pure helpers rather than a custom hook so no caller has to
 * give up its own refs, state, or lifecycle. Extracting them here means a fix to
 * e.g. dedupe logic lands in every place at once. Lives in lib (not under
 * pages/MarketView) so lib/ never imports a page module.
 */

import { basisOf, fillBasis, isRebuilt, type SeriesBasis } from './seriesBasis';
import { chartSecToDateStr, dateStrInTz, utcMsToChartSec } from '@/lib/utils';
import { BarsNotAvailableError, dailyCalendar, fetchBarsSeries, headerToMeta, toChartBars } from './barsClient';
import { isIndexFamilySpelling, timezoneForSymbol, US_MARKET_TZ } from './exchanges';
import { intervalToSchema } from './marketProtocol';
import { onUSTradeCalendar, onUTCTradeCalendar, symbolTradeDate, symbolTradeDateOfChartSec, venueTradeDate, venueTradeDateOfChartSec } from './marketSession';
import type { ChartBar, LoaderMeta } from './marketProtocol';
import {
  BARS_PER_DAY, INTERVAL_SECONDS,
  INITIAL_LOAD_DAYS, SCROLL_CHUNK_DAYS,
  STAGE1_LOAD_DAYS,
  WS_RECONCILE_POLL_MS,
  WS_STALE_WINDOW_MS,
} from './chartConstants';
import { fetchStockData } from './legacyBars';

export interface TimedBar {
  time: number;
}

/**
 * Format a Date as YYYY-MM-DD in America/New_York wall-clock. Date-only
 * request bounds are venue trading dates, so using UTC (`toISOString`)
 * produces off-by-one errors in the ~4h window between ET evening and UTC
 * midnight — the caller asks for "tomorrow" and gets empty intraday data.
 * For foreign symbols use `dateStrInTz(d, timezoneForSymbol(sym))` instead —
 * an ET "today" is already tomorrow in Asia while those venues trade.
 */
export function etDateStr(d: Date = new Date()): string {
  // 'en-CA' gives ISO-8601 style YYYY-MM-DD.
  return dateStrInTz(d, US_MARKET_TZ);
}

/**
 * Decide the initial from/to date range for a given bar interval.
 *
 * Uses `STAGE1_LOAD_DAYS[interval]` when defined (fast first render, with a
 * background stage-2 backfill filling the rest of `INITIAL_LOAD_DAYS`);
 * otherwise falls back to `INITIAL_LOAD_DAYS[interval]`. `maxMaPeriod` adds
 * lookback overhead so moving averages can render on the first paint
 * without waiting for the backfill — pass 0 (or omit) when the caller has
 * no MAs to warm up (the dashboard widget's case). `tz` is the symbol's
 * venue timezone — "today" must be the venue's trading date (an ET "today"
 * excludes the session an Asian venue is currently trading, and a New York
 * evening's calendar date excludes the overnight session already trading).
 *
 * Returns `{ fromStr: undefined, toStr: undefined }` when `days === 0`,
 * which the backend treats as "full available history".
 */
export function computeInitialLoadRange(
  interval: string,
  { now = new Date(), maxMaPeriod = 0, tz = US_MARKET_TZ, days: windowDays, usTradeDate }:
    { now?: Date; maxMaPeriod?: number; tz?: string; days?: number; usTradeDate?: boolean } = {},
): { fromStr?: string; toStr?: string; days: number } {
  const days = windowDays ?? ((interval in STAGE1_LOAD_DAYS)
    ? STAGE1_LOAD_DAYS[interval]
    : (INITIAL_LOAD_DAYS[interval] ?? 90));
  if (days <= 0) return { fromStr: undefined, toStr: undefined, days: 0 };

  const overheadDays = maxMaPeriod > 0
    ? Math.ceil((maxMaPeriod / (BARS_PER_DAY[interval] || 1)) * 1.5)
    : 0;

  const toStr = venueTradeDate(now, tz, usTradeDate);
  const from = new Date(now);
  // UTC sessions include today. A 60-day request starting 60 midnights
  // ago asks for 61 dates and can miss the provider's retention window.
  if (tz === 'UTC' && interval !== '1day') from.setUTCDate(from.getUTCDate() - days - overheadDays + 1);
  else from.setDate(from.getDate() - days - overheadDays);
  return { fromStr: dateStrInTz(from, tz), toStr, days };
}

// A layout loads its full initial window in one pass across all symbols.
// Single charts may request a smaller first page and backfill in the background.
export function fetchInitialBars(symbol: string, interval: string,
  { signal, maxMaPeriod, days, chartTz }: { signal: AbortSignal; maxMaPeriod?: number; days?: number; chartTz?: string }) {
  const tz = onUTCTradeCalendar(symbol) ? 'UTC' : timezoneForSymbol(symbol);
  const { fromStr, toStr } = computeInitialLoadRange(interval, {
    maxMaPeriod, tz, days, usTradeDate: interval !== '1day' && onUSTradeCalendar(symbol),
  });
  return fetchStockData(symbol, interval, fromStr, toStr, { signal, chartTz });
}

/**
 * Compute a logical-range window that centers the latest bar on the chart
 * with roughly half the container width reserved as empty future-space on
 * the right. Used by MarketView's and the dashboard's default view.
 */
export function centerLatestBarView({
  chartWidth,
  barSpacing,
  dataLen,
}: {
  chartWidth: number;
  barSpacing: number;
  dataLen: number;
}): { from: number; to: number } {
  const halfBars = Math.floor(chartWidth / barSpacing / 2);
  return { from: dataLen - halfBars, to: dataLen + halfBars };
}

/**
 * Visible logical range that fills the chart with the latest bars, leaving a
 * right gutter after the last bar. A narrow host (a side panel) wants every
 * pixel showing data; the centered view above spends half of them on empty
 * future space. `rightGutter` is the fraction of the width kept empty: the
 * default is just enough for the last-value label, a page that still wants
 * some breathing room passes more. A series shorter than the window keeps
 * its last bar at the gutter edge, so `from` goes negative rather than the
 * bars packing left with the room on the wrong side.
 */
export function fillLatestBarsView({
  chartWidth,
  barSpacing,
  dataLen,
  rightGutter = 0.06,
}: {
  chartWidth: number;
  barSpacing: number;
  dataLen: number;
  rightGutter?: number;
}): { from: number; to: number } {
  const bars = Math.max(1, Math.floor(chartWidth / barSpacing));
  // The gutter never takes the whole window: the last bar always stays in it.
  const gutter = Math.min(Math.max(2, Math.floor(bars * rightGutter)), bars - 1);
  const from = dataLen - bars + gutter;
  return { from, to: from + bars };
}

export type DefaultBarsView = 'centered' | 'fill';

/**
 * Below this chart width a `centered` default view packs the latest bars
 * instead of leaving the right half empty: centering on 720px would show under
 * 360px of bars, about 50 daily bars at the 7px target spacing
 * (`TARGET_BAR_SPACING`). `NARROW_CENTERED_GUTTER` is the fraction of the
 * width kept clear after the last bar in that case, wider than a `fill`
 * host's flush gutter so the page still reads as "room to the right". This is
 * a different measure from the toolbar's 710px breakpoint
 * (`TOOLBAR_WIDTH_BREAKPOINTS` in MarketView/utils/toolbarTiers): that one
 * takes the container minus the host's lead and trail slots and decides what
 * the toolbar row can hold, this one takes the chart's own width and decides
 * how much of it a centered view would waste.
 */
export const NARROW_CENTERED_VIEW_PX = 720;
export const NARROW_CENTERED_GUTTER = 0.15;

/**
 * The visible logical range a chart frames its latest bars in after a load,
 * from the host's preference and the width it actually has: `fill` packs the
 * bars flush, `centered` centers the last bar while the chart is wide enough
 * for that to leave a useful amount of history and packs with a wider gutter
 * once it is not.
 */
export function defaultBarsView({
  defaultView,
  chartWidth,
  barSpacing,
  dataLen,
}: {
  defaultView: DefaultBarsView;
  chartWidth: number;
  barSpacing: number;
  dataLen: number;
}): { from: number; to: number } {
  const frameArgs = { chartWidth, barSpacing, dataLen };
  if (defaultView === 'fill') return fillLatestBarsView(frameArgs);
  if (chartWidth < NARROW_CENTERED_VIEW_PX) {
    return fillLatestBarsView({ ...frameArgs, rightGutter: NARROW_CENTERED_GUTTER });
  }
  return centerLatestBarView(frameArgs);
}

/**
 * Merge a set of newly-fetched bars into an existing, time-sorted timeline,
 * de-duplicating by `.time`. On a time collision the INCOMING bar wins — the
 * server (or a fresher delta poll) is authoritative, and the forming head bar
 * is re-served with the SAME timestamp as its value updates, so a merge that
 * kept the existing bar would freeze the last candle. Returns the merged array
 * plus the number of bars that landed *before* the existing data (the prepend
 * count — callers use this to compensate the visible logical range so the
 * user's current viewport doesn't jump when older history arrives).
 */
export function dedupeMergeByTime<T extends TimedBar>(
  existing: T[],
  incoming: T[],
): { merged: T[]; prependedCount: number } {
  if (!incoming?.length) return { merged: existing, prependedCount: 0 };
  const map = new Map(existing.map((d) => [d.time, d]));
  for (const d of incoming) map.set(d.time, d);
  const merged = Array.from(map.values()).sort((a, b) => a.time - b.time);
  return { merged, prependedCount: merged.length - existing.length };
}

/**
 * Given the chart timestamp of the current oldest bar, produce the YYYY-MM-DD
 * from/to date strings for a fetch that asks for `days` worth of bars
 * *before* that point: `to` is the trade date before the oldest bar's, so the
 * new range doesn't overlap with what we already have. Request dates select
 * by trade date, and a New York trade date opens at 21:00 the evening before
 * (`tz` is the venue's), so the oldest bar's calendar date would skip a day.
 */
export function rangeBeforeOldest(
  oldestSec: number,
  days: number,
  tz: string,
): { fromStr: string; toStr: string } {
  const to = new Date(`${venueTradeDateOfChartSec(oldestSec, tz)}T00:00:00Z`);
  to.setUTCDate(to.getUTCDate() - 1);
  const from = new Date(to);
  from.setUTCDate(from.getUTCDate() - days);
  const iso = (d: Date) => d.toISOString().split('T')[0];
  return { fromStr: iso(from), toStr: iso(to) };
}

// Translate the plotted coordinate to the date the history endpoint accepts.
// A mixed-venue axis uses real UTC seconds. A UTC pair on the New York
// display clock crosses midnight at 19:00 or 20:00 depending on DST.
export function barRequestDate(symbol: string, seconds: number, chartTz?: string) {
  if (chartTz === 'UTC') return onUTCTradeCalendar(symbol) ? chartSecToDateStr(seconds) : symbolTradeDate(seconds * 1000, symbol);
  if (!onUTCTradeCalendar(symbol)) return symbolTradeDateOfChartSec(seconds, symbol);
  const midnight = (Math.floor(seconds / 86400) + 1) * 86400;
  return chartSecToDateStr(seconds >= utcMsToChartSec(midnight * 1000, timezoneForSymbol(symbol)) ? midnight : seconds);
}

/** Dated history and the loaded series disagree. A retry must refresh the seed. */
export class HistoryBasisChanged extends Error {
  constructor(readonly symbol: string) {
    super('History price basis changed');
  }
}

// Look across multi-year trading gaps without an extra request for a new listing.
// A dated page only establishes what was loaded within its bounds.
export function historyPageDays(interval: string) {
  return interval === '1day' ? 5 * 366 : SCROLL_CHUNK_DAYS[interval];
}

interface EarlierBarsOptions {
  signal?: AbortSignal;
  chartTz?: string;
  priceTreatment?: string;
}

export async function fetchEarlierBars(symbol: string, interval: string, before: number, range: number | { since: number },
  { signal, chartTz, priceTreatment }: EarlierBarsOptions = {}) {
  const read = async (from: string, to: string, since = -Infinity) => {
    const result = await fetchStockData(symbol, interval, from, to, { signal, chartTz });
    // Dated keys have independent revisions. Only their price basis must match.
    if (result.error) return { data: [], error: result.error };
    if (isRebuilt({ priceTreatment }, result.meta ?? {})) throw new HistoryBasisChanged(symbol);
    const data = result.data.filter(bar => bar.time >= since && bar.time < before);
    if (!data.length && result.meta?.truncated) return { data, error: 'History truncated' };
    return { data };
  };
  const date = barRequestDate(symbol, before, chartTz);
  // A linked axis supplies an exact window. Its endpoints can fall inside
  // different trading days across venues. Only the group may probe further.
  if (typeof range !== 'number') return read(barRequestDate(symbol, range.since, chartTz), date, range.since);
  const { fromStr, toStr } = rangeBeforeOldest(Date.parse(date) / 1000, range, 'UTC');
  const page = await read(fromStr, toStr);
  // An intraday page can fall entirely inside a holiday or trading halt.
  // Look one window further, without repeatedly paging a delisted symbol.
  if (interval === '1day' || page.data.length || page.error || signal?.aborted) return page;
  const earlier = rangeBeforeOldest(Date.parse(fromStr) / 1000, Math.max(range, 7), 'UTC');
  return read(earlier.fromStr, earlier.toStr);
}

/**
 * Advance the delta-poll watermark cursor given a freshly-served header
 * watermark. Forward-only against ordinary jitter (an out-of-order response
 * must not rewind the cursor a few bars) — but an incoming watermark more than
 * one bucket OLDER than the cursor means the server envelope was rebuilt
 * (re-pin, cache eviction) and is adopted: holding the newer cursor would
 * leave `after=` past every server bar, freezing the delta stream permanently.
 * A null incoming watermark (empty/failed poll) never moves the cursor.
 */
export function advanceWatermark(
  current: number | null | undefined,
  incoming: number | null | undefined,
  intervalSec: number,
): number | null {
  if (incoming == null) return current ?? null;
  if (current == null) return incoming;
  if (incoming < current - intervalSec * 1000) return incoming;
  return Math.max(current, incoming);
}

// Check the server's basis before merging any bars, even on an empty delta.
// A changed series must be seeded again, without the old polling cursor.
export function nextBarsCursor(interval: string, previous: { basis: SeriesBasis; watermark: number | null },
  meta: Partial<LoaderMeta>) {
  const served = basisOf(meta);
  const rebuilt = isRebuilt(previous.basis, served);
  return {
    rebuilt,
    basis: rebuilt ? served : fillBasis(previous.basis, served),
    watermark: rebuilt ? null : advanceWatermark(previous.watermark, meta.watermark, INTERVAL_SECONDS[interval] ?? 60),
  };
}

/**
 * Decide whether a delta-poll tick should be skipped because WS is driving
 * the forming bar. Skips only while the WS feed is healthy (a tick within
 * `WS_STALE_WINDOW_MS`) AND the periodic reconcile isn't due — one poll per
 * `WS_RECONCILE_POLL_MS` always gets through as the authoritative correction
 * (fold drift, suspend/resume holes, server-side revisions, MA/RSI refresh).
 */
export function shouldSkipPollWhileWsHealthy(
  lastWsTickAt: number,
  lastReconcileAt: number,
  now: number,
): boolean {
  const wsHealthy = lastWsTickAt > now - WS_STALE_WINDOW_MS;
  const reconcileDue = lastReconcileAt <= now - WS_RECONCILE_POLL_MS;
  return wsHealthy && !reconcileDue;
}

export interface BarsDeltaResult {
  /**
   * `'protocol'` — only records newer than `watermark` (server-filtered via
   * `after=`). `'legacy'` — a full re-fetch of the window from the watermark's
   * venue date to today; callers dedupe-merge by time either way.
   */
  bars: ChartBar[];
  meta: LoaderMeta;
  source: 'protocol' | 'legacy';
}

const EMPTY_META: LoaderMeta = { watermark: null, complete: false, marketPhase: null };

/**
 * Fetch bars newer than `watermark` via the protocol endpoint's `after=` delta
 * mode, falling back to a single legacy full re-fetch when the endpoint isn't
 * available (404 / network). The legacy window starts at the watermark's
 * venue date (delta-sized) when we have one, else the last few days.
 *
 * Callers merge `bars` into their timeline by `.time` (protocol bars are
 * already newer-only; legacy bars are the full window) and persist
 * `meta.watermark` to drive the next delta poll.
 */
export async function fetchBarsDelta(
  instrument: string,
  interval: string,
  watermark: number | null | undefined,
  { assetClass, signal, chartTz }: { assetClass?: string; signal?: AbortSignal; chartTz?: string } = {},
): Promise<BarsDeltaResult> {
  const schema = intervalToSchema(interval);
  const tz = timezoneForSymbol(instrument);
  const calendar = schema === 'ohlcv-1d' ? dailyCalendar(instrument) : undefined;
  try {
    const res = await fetchBarsSeries(instrument, schema, {
      after: watermark ?? undefined,
      // Match fetchStockData's route. Bare COMP is a stock even though it also names an index.
      assetClass: assetClass ?? (isIndexFamilySpelling(instrument) ? 'index' : 'equity'),
      signal,
    });
    // The server resolves bare pairs (BTCUSD, EURUSD) to a venue key.
    const key = res.series.header.instrument_key;
    const utcPair = key && onUTCTradeCalendar(key);
    return {
      bars: toChartBars(res.series.records, chartTz ?? tz, calendar && utcPair ? dailyCalendar(key) : calendar),
      meta: headerToMeta(res.series.header, res.cache),
      source: 'protocol',
    };
  } catch (err) {
    if (!(err instanceof BarsNotAvailableError)) throw err;
    // Legacy fallback — one full re-fetch.
    const usTradeDate = onUSTradeCalendar(instrument);
    const calendarTz = onUTCTradeCalendar(instrument) ? 'UTC' : tz;
    const toStr = venueTradeDate(Date.now(), calendarTz, usTradeDate);
    let fromStr: string;
    if (watermark != null) {
      fromStr = venueTradeDate(watermark, calendarTz, usTradeDate);
    } else {
      const d = new Date();
      d.setDate(d.getDate() - 3);
      fromStr = dateStrInTz(d, calendarTz);
    }
    const result = await fetchStockData(instrument, interval, fromStr, toStr, { signal, chartTz });
    if (result.error) throw new Error(result.error, { cause: err });
    return { bars: result.data ?? [], meta: result.meta ?? EMPTY_META, source: 'legacy' };
  }
}
