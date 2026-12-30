/**
 * The bars a feed replay steps through when the chart's own (recent) bars do
 * not reach back to it: one window from the lookback before the feed's start
 * through its end, read in pieces a provider serves whole. An upstream may
 * answer a long window with only its latest stretch, so minute intervals are
 * asked a few days at a time and daily ones a decade at a time, a few
 * requests at once.
 */

import { dedupeMergeByTime, barRequestDate } from '@/lib/bars/chartDataLoaders';
import { BARS_PER_DAY } from '@/lib/bars/chartConstants';
import { isRebuilt } from '@/lib/bars/seriesBasis';
import { chartSecToDateStr } from '@/lib/utils';
import type { DailyCloses } from './previousClose';
import { fetchStockData, type ChartBar, type StockDataResult } from '@/lib/bars';
import { DAY, isDailyInterval, REPLAY_LOOKBACK_BARS, tradesWeekdaysOnly } from './replayModel';

/**
 * Days per request by interval, under what a provider walks in one read. A
 * daily read is capped too: a provider may answer with only its latest few
 * thousand bars, which on a feed decades long drops the lookback.
 */
const CHUNK_DAYS: Record<string, number> = {
  '1min': 2, '5min': 7, '15min': 30, '30min': 20, '1hour': 60, '4hour': 120, '1day': 3650,
};
const CONCURRENCY = 4;

/** Calendar days that hold `bars` bars of `interval`, weekends and holidays allowed for. */
export function lookbackDays(interval: string, bars = REPLAY_LOOKBACK_BARS): number {
  if (isDailyInterval(interval)) return Math.ceil(bars * 1.5) + 7;
  // BARS_PER_DAY counts the extended day; a regular-hours listing has fewer, hence the margin.
  return Math.max(5, Math.ceil((bars * 3) / (BARS_PER_DAY[interval] ?? 16)) + 4);
}

export { tradesWeekdaysOnly } from './replayModel';

/**
 * The request windows that cover `[from, to]` (YYYY-MM-DD), oldest first.
 * With `weekdaysOnly` (`tradesWeekdaysOnly`), less those that hold only a
 * Saturday and a Sunday, which can hold no bars of such a symbol.
 */
export function chunkWindows(from: string, to: string, interval: string, weekdaysOnly: boolean): { from: string; to: string }[] {
  const days = CHUNK_DAYS[interval];
  if (!days) return [{ from, to }];
  const out: { from: string; to: string }[] = [];
  const end = Date.parse(`${to}T00:00:00Z`);
  for (let t = Date.parse(`${from}T00:00:00Z`); t <= end; t += days * DAY * 1000) {
    const last = Math.min(end, t + (days - 1) * DAY * 1000);
    if (weekdaysOnly && weekendOnly(t, last)) continue;
    out.push({ from: new Date(t).toISOString().slice(0, 10), to: new Date(last).toISOString().slice(0, 10) });
  }
  return out;
}

function weekendOnly(fromMs: number, toMs: number): boolean {
  for (let t = fromMs; t <= toMs; t += DAY * 1000) {
    const weekday = new Date(t).getUTCDay();
    if (weekday !== 0 && weekday !== 6) return false;
  }
  return true;
}

/** Why a replay's bars could not be had. */
export type ReplayTapeProblem =
  /** A window failed, and failed again on its one retry. */
  | 'failed'
  /** A window came back cut short by the provider's bar limit, so it lacks part of its span. */
  | 'truncated'
  /** Two windows, or a window and the chart, are on different price adjustments. */
  | 'basis'
  /** No bar falls in the feed's window: none came, or only the lookback before it did. */
  | 'empty';

/** The replay's bars are unusable; `message` says which and where, for a log or a detail line. */
export class ReplayTapeError extends Error {
  override name = 'ReplayTapeError';
  constructor(
    readonly problem: ReplayTapeProblem,
    message: string,
    /** The request window it concerns, YYYY-MM-DD. */
    readonly window?: { from: string; to: string },
  ) {
    super(message);
  }
}

export interface ReplayTapeRequest {
  symbol: string;
  interval: string;
  /** Chart seconds of the feed's first and last bar. */
  start: number;
  end: number;
  chartTz?: string;
  /** The adjustment the chart's own bars are on, when it has them; every window must agree with it. */
  priceTreatment?: string;
  /**
   * The bars of an account still going on, whose newest are still forming:
   * read fresh, kept by no cache. Of a `tail`, only those from `start` on, for
   * a tape that holds the ones before: no lookback, and none at all is no
   * failure.
   */
  fresh?: 'whole' | 'tail';
  signal?: AbortSignal;
}

/** A replay's bars, and what is taken out of their prices, where any window says (`raw`, `split_adjusted`, `dividend_adjusted`). */
export interface ReplayTape {
  bars: ChartBar[];
  priceTreatment?: string;
}

export type ReplayTapeLoader = (request: ReplayTapeRequest) => Promise<ReplayTape>;

/**
 * The bars for a feed replay. Every window must answer whole: one that fails
 * is asked once more, and one that fails again, comes back truncated, or is
 * on another price adjustment than the rest (or than `priceTreatment`)
 * rejects the tape with a `ReplayTapeError`. A window may answer with no
 * bars (a weekend, a holiday, a span before the listing): the account's
 * records there show at the next bar, and the readout says so
 * (`coverageNote`); a tape with no bar in the window at all fails as `empty`
 * once the feed is laid on it.
 */
export async function fetchReplayTape({ symbol, interval, start, end, chartTz, priceTreatment, fresh, signal }: ReplayTapeRequest): Promise<ReplayTape> {
  const tail = fresh === 'tail';
  const from = barRequestDate(symbol, tail ? start : start - lookbackDays(interval) * DAY, chartTz);
  const to = barRequestDate(symbol, end, chartTz);
  const windows = chunkWindows(from, to, interval, tradesWeekdaysOnly(symbol));
  const pages: ChartBar[][] = new Array(windows.length);
  const bases: (string | undefined)[] = new Array(windows.length);
  let problem: ReplayTapeError | undefined;
  let next = 0;
  const read = async (w: { from: string; to: string }): Promise<StockDataResult> => {
    const first = await fetchStockData(symbol, interval, w.from, w.to, { signal, chartTz });
    if (!first.error || signal?.aborted) return first;
    return fetchStockData(symbol, interval, w.from, w.to, { signal, chartTz });
  };
  const worker = async () => {
    while (!problem && next < windows.length && !signal?.aborted) {
      const i = next++;
      const w = windows[i];
      const result = await read(w);
      if (signal?.aborted || problem) return;
      const span = `${symbol} ${interval} bars from ${w.from} to ${w.to}`;
      if (result.error) problem = new ReplayTapeError('failed', `${span} failed to load: ${result.error}`, w);
      else if (result.meta?.truncated) problem = new ReplayTapeError('truncated', `${span} came back cut short`, w);
      else {
        pages[i] = result.data;
        bases[i] = result.meta?.priceTreatment;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, windows.length) }, worker));
  if (signal?.aborted) throw new DOMException('Aborted', 'AbortError');
  if (problem) throw problem;
  // A window that does not say its basis proves nothing, as on the history path (`isRebuilt`).
  const basis = priceTreatment ?? bases.find((b) => b != null);
  const odd = bases.findIndex((b) => isRebuilt({ priceTreatment: basis }, { priceTreatment: b }));
  if (odd >= 0) {
    const w = windows[odd];
    throw new ReplayTapeError('basis', `${symbol} ${interval} bars from ${w.from} to ${w.to} are ${bases[odd]}, the rest ${basis}`, w);
  }
  const { merged: bars } = dedupeMergeByTime<ChartBar>([], pages.flat());
  if (!bars.length && !tail) throw new ReplayTapeError('empty', `No ${symbol} ${interval} bars from ${from} to ${to}`, { from, to });
  return { bars, priceTreatment: basis };
}

/** `symbol`'s daily closes over the span the server gives unasked, longer than any intraday chart opens with. */
export async function fetchDailyCloses(symbol: string, signal?: AbortSignal): Promise<DailyCloses> {
  const { data, meta, error } = await fetchStockData(symbol, '1day', undefined, undefined, { signal });
  if (error) throw new Error(error);
  return {
    symbol,
    days: data.map((bar) => ({ date: chartSecToDateStr(bar.tradeDay ?? bar.time), close: bar.close })),
    priceTreatment: meta?.priceTreatment,
  };
}
