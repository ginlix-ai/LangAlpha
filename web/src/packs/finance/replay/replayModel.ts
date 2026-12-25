/**
 * Bar replay without a chart: where a time lands among the bars, and the
 * quote at the bar the playhead is on. Everything here is indexed by the
 * tape, the bars the replay steps through, so the chart asks per step in
 * O(log n).
 */

export interface TapeBar {
  time: number;
  close: number;
}

export const DAY = 86400;

/** An interval whose bars are dates rather than times of day. */
export function isDailyInterval(interval: string): boolean {
  return interval === '1day';
}

/** Index of the last bar whose open time is at or before `t`; -1 when `t` is before the first. */
export function barIndexAt(bars: readonly { time: number }[], t: number): number {
  let lo = 0;
  let hi = bars.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (bars[mid].time <= t) lo = mid + 1;
    else hi = mid;
  }
  return lo - 1;
}

// ── The quote ──

/** A bar's own figures, the quote a replay shows for the bar the playhead is on. */
export interface QuoteBar extends TapeBar {
  open: number;
  high: number;
  low: number;
  volume?: number | null;
}

export interface ReplayQuote {
  bar: QuoteBar;
  /** The close of the bar before, which the change is measured against. */
  prevClose: number | null;
  /** High and low over the year to the bar; null when the bars do not reach back a year, or are intraday. */
  high52: number | null;
  low52: number | null;
}

const YEAR = 365 * DAY;

/**
 * The quote as of bar `idx`: the bar, the close before it and the 52-week
 * range over the bars at or before it. A minute replay carries days of bars,
 * not a year, so its range is left out rather than guessed short.
 */
export function quoteAt(tape: readonly QuoteBar[], idx: number, interval: string): ReplayQuote | null {
  const bar = tape[idx];
  if (!bar) return null;
  const prevClose = idx > 0 ? tape[idx - 1].close : null;
  if (!isDailyInterval(interval) || tape[0].time > bar.time - YEAR + 7 * DAY) {
    return { bar, prevClose, high52: null, low52: null };
  }
  let high = -Infinity;
  let low = Infinity;
  for (let i = idx; i >= 0 && tape[i].time > bar.time - YEAR; i--) {
    if (tape[i].high > high) high = tape[i].high;
    if (tape[i].low < low) low = tape[i].low;
  }
  return { bar, prevClose, high52: high, low52: low };
}
