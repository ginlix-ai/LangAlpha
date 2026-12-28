/**
 * Bar replay without a chart: where a time lands among the bars, and which of
 * a replayed account's records (`ReplayFeed`) stand at the bar the playhead is
 * on. The figures are the producer's own; nothing here works one out from the
 * fills. Everything is indexed by the tape, the bars the replay steps through,
 * so a step is a look-up.
 *
 * One rule (`holds`) says what a bar contains, for where a record shows, for
 * the coverage note and for whether a row is current. A missing bar can so
 * delay what the account did, never show it early (`coverageNote`).
 */

import type { SeriesMarker, Time } from 'lightweight-charts';
import type { ReplayFeed } from './replayFeed';
import { INTERVAL_SECONDS } from '@/lib/bars/chartConstants';
import { displaySpelling, isIndexFamilySpelling, regularHoursForSymbol, timezoneForSymbol, usClassShare, venueLabelForSymbol } from '@/lib/bars/exchanges';
import { onUSTradeCalendar } from '@/lib/bars/marketSession';
import { utcMsToChartSec } from '@/lib/utils';

export interface TapeBar {
  time: number;
  high: number;
  low: number;
  close: number;
}

/** Bars of lookback before a feed's start: what the chart's longest moving average needs to be there on its first bar. */
export const REPLAY_LOOKBACK_BARS = 200;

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

/** The last position whose value is at or below `v` in an ascending array; -1 when none is. */
function lastAtOrBelow(sorted: ArrayLike<number>, v: number): number {
  let lo = 0;
  let hi = sorted.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (sorted[mid] <= v) lo = mid + 1;
    else hi = mid;
  }
  return lo - 1;
}

/**
 * A feed time as the order of events has it: its instant, or in a daily feed
 * the end of its UTC date, whatever hour the producer stamped it at.
 */
export function feedMoment(feedInterval: string): (t: number) => number {
  return isDailyInterval(feedInterval) ? (t) => Math.floor(t / DAY) * DAY + DAY - 1 : (t) => t;
}

/**
 * The stretch holding a feed time, by date in a daily feed; -1 for none. A
 * feed without `stretches` is one that holds every time.
 */
export function stretchFinder({ interval, stretches }: Pick<ReplayFeed, 'interval' | 'stretches'>): (t: number) => number {
  if (!stretches) return () => 0;
  const at = feedMoment(interval);
  const starts = stretches.map((s) => at(s.start));
  const ends = stretches.map((s) => at(s.end));
  return (t) => {
    const k = lastAtOrBelow(starts, at(t));
    return k >= 0 && at(t) <= ends[k] ? k : -1;
  };
}

/**
 * A feed time (epoch seconds, UTC) on the chart's clock, by the FEED's
 * interval. A daily feed's time is a date, so it stands for the end of its
 * UTC date: on a daily chart that date's bar, on an intraday chart the last
 * bar of that date. An intraday time is moved to the venue's wall clock, the
 * chart's own encoding (`utcMsToChartSec`), and lands on the bar holding it
 * on any chart. Where the clocks go back the chart has the repeated hour once,
 * so its second pass reads as the hour's end: late, never early or out of order.
 */
export function chartClock(feedInterval: string, tz: string): (t: number) => number {
  if (isDailyInterval(feedInterval)) return feedMoment(feedInterval);
  // The zone's offset holds for the hour, and an Intl read per row is slow on a long ledger.
  const offsets = new Map<number, number>();
  const offsetAt = (hour: number) => {
    let offset = offsets.get(hour);
    if (offset === undefined) {
      offset = utcMsToChartSec(hour * 3600 * 1000, tz) - hour * 3600;
      offsets.set(hour, offset);
    }
    return offset;
  };
  return (t) => {
    const hour = Math.floor(t / 3600);
    const offset = offsetAt(hour);
    return offset < offsetAt(hour - 1) ? (hour + 1) * 3600 + offset : t + offset;
  };
}

/** A chart time of the clock `from` as the same instant on the clock `to`. */
export function onClock(t: number, from: string, to: string): number {
  // The offset at the instant itself: a first guess an offset away can sit across a clock change, a second cannot.
  let utc = t;
  for (let i = 0; i < 2; i++) utc = t - (utcMsToChartSec(utc * 1000, from) - utc);
  return utcMsToChartSec(utc * 1000, to);
}

/**
 * Whether `next`, read of the same account as `before`, is it brought up to
 * date: `before` was still going on (`open`), and `next` has its interval, its
 * start and its stretches, each starting where it did. The window's end and
 * the last stretch's may have moved, the words may read otherwise, and `next`
 * may have stopped. A chart keeps its place over such a feed.
 */
export function continuesFeed(before: ReplayFeed, next: ReplayFeed): boolean {
  if (!before.open || before.interval !== next.interval || before.start !== next.start) return false;
  const [was, now] = [before.stretches ?? [], next.stretches ?? []];
  return was.length === now.length && was.every((s, i) => s.start === now[i].start);
}

// ── The feed on the chart's clock ──

/** The parts of a feed that do not depend on which bars it is laid on. */
export interface PreparedFeed {
  feed: ReplayFeed;
  /** The chart's interval. */
  interval: string;
  /** Seconds a chart bar spans at most (`barEnd`). */
  span: number;
  /** The feed's times are dates (a daily feed), each standing for its whole UTC date. */
  dated: boolean;
  /**
   * Feed times on the chart's clock, for the fills and ledger rows at or
   * before the feed's `end`: the ones after it are left out of everything
   * and counted in `beyond`. They say which bar a record shows on; which of
   * two records came first is for `fillAt` and `ledgerAt`, since the clock
   * reads the two passes of a repeated hour as one time.
   */
  fillTime: Float64Array;
  ledgerTime: Float64Array;
  /** The same records' moments (`moment`). */
  fillAt: Float64Array;
  ledgerAt: Float64Array;
  start: number;
  end: number;
  /** Fills and ledger rows after the feed's `end`. */
  beyond: number;
  /** Running peak of equity per ledger row, from its stretch's first row. */
  peak: Float64Array;
  /**
   * The stretch each kept ledger row is in, and each stretch's first row (-1
   * where it has none). A feed without `stretches` is one stretch that holds
   * every row.
   */
  ledgerStretch: Int32Array;
  firstRow: Int32Array;
  /** Of a ledger row, whether it is provisional (`ReplayFeed.open`). */
  provisional: (row: number) => boolean;
  /** A feed time on the chart's clock. */
  clock: (t: number) => number;
  /** A feed time as the order of events has it (`feedMoment`). */
  moment: (t: number) => number;
  /** Whether a feed time is after the feed's `end`. */
  past: (t: number) => boolean;
}

/**
 * A feed read for the chart's clock. `clock` is the venue's wall clock
 * (`chartClock(feed.interval, tz)`); a daily feed's times are dates and take
 * the date rule whatever clock is passed, so the rule follows the feed's
 * interval, never the chart's. `interval` is the chart's, whose bar span
 * decides which bar contains a time.
 */
export function prepareFeed(feed: ReplayFeed, clock: (t: number) => number, interval: string): PreparedFeed {
  const dated = isDailyInterval(feed.interval);
  const moment = feedMoment(feed.interval);
  const at = dated ? moment : clock;
  // The window's end is inclusive, by date for a daily feed. Times are sorted, so what is past it is a tail.
  const past = (t: number) => moment(t) > moment(feed.end);
  const kept = (times: readonly number[], as: (t: number) => number) => {
    const k = times.findIndex(past);
    return Float64Array.from(k < 0 ? times : times.slice(0, k), as);
  };
  const fillTime = kept(feed.fills.time, at);
  const ledgerTime = kept(feed.ledger.time, at);
  const ledgerAt = kept(feed.ledger.time, moment);
  const stretchOf = stretchFinder(feed);
  const ledgerStretch = Int32Array.from(ledgerTime, (_, r) => stretchOf(feed.ledger.time[r]));
  const firstRow = new Int32Array(feed.stretches?.length ?? 1).fill(-1);
  const peak = new Float64Array(ledgerTime.length);
  let high = -Infinity;
  for (let r = 0; r < peak.length; r++) {
    const k = ledgerStretch[r];
    if (k >= 0 && firstRow[k] < 0) {
      firstRow[k] = r;
      high = -Infinity;
    }
    peak[r] = high = Math.max(high, feed.ledger.equity[r]);
  }
  const since = feed.open ? moment(feed.open.since) : Infinity;
  return {
    feed, interval, span: isDailyInterval(interval) ? DAY : INTERVAL_SECONDS[interval] ?? 60, dated, clock: at, moment, past,
    fillTime, ledgerTime, fillAt: kept(feed.fills.time, moment), ledgerAt, peak, ledgerStretch, firstRow, start: at(feed.start), end: at(feed.end),
    provisional: (row) => ledgerAt[row] >= since,
    beyond: feed.fills.time.length - fillTime.length + feed.ledger.time.length - ledgerTime.length,
  };
}

/** The bars a feed is laid on, and when the chart symbol's session closes on them (`sessionCloseFor`). */
type Bed = Pick<ReplayModel, 'prepared' | 'tape' | 'sessionClose'>;

/**
 * When chart bar `i` ends: the earliest of its open plus the chart's interval,
 * the next bar's open, and the regular session's close on the bar's date
 * where the bar opens before it and the close is known (`sessionCloseFor`).
 * So the hour bar at 15:30 ends at 16:00, and a record at 16:05 is after it.
 * An early close is not known here: the last bar of such a day runs on to
 * its open plus the interval.
 */
function barEnd({ prepared, tape, sessionClose }: Bed, i: number): number {
  const open = tape[i].time;
  let end = open + prepared.span;
  if (i + 1 < tape.length) end = Math.min(end, tape[i + 1].time);
  if (sessionClose != null) {
    const close = open - (open % DAY) + sessionClose;
    if (open < close) end = Math.min(end, close);
  }
  return end;
}

/**
 * Whether bar `i` contains chart-clock time `t`, the one rule for where a
 * record shows, the coverage note and whether a row is current: [open,
 * `barEnd`), or for a dated feed, the bar is on `t`'s date.
 */
function holds(bed: Bed, i: number, t: number): boolean {
  const { prepared, tape } = bed;
  if (i < 0 || i >= tape.length) return false;
  const open = tape[i].time;
  return prepared.dated ? open <= t && open >= t - (t % DAY) : open <= t && t < barEnd(bed, i);
}

/** The bar a chart-clock time is visible from: the one containing it, else the first opening after it; the tape's length past the last. */
function visibleBar(bed: Bed, t: number): number {
  const i = barIndexAt(bed.tape, t);
  return holds(bed, i, t) ? i : i + 1;
}

/** `visibleBar` of each of `times` (sorted), in one forward pass. */
function visibleBars(bed: Bed, times: Float64Array): Int32Array {
  const { tape } = bed;
  const out = new Int32Array(times.length);
  let i = -1;
  for (let k = 0; k < times.length; k++) {
    while (i + 1 < tape.length && tape[i + 1].time <= times[k]) i++;
    out[k] = holds(bed, i, times[k]) ? i : i + 1;
  }
  return out;
}

/** A fill of the chart symbol, at the bar it is visible from (the tape's length past its last bar). */
export interface ReplayFill {
  bar: number;
  side: 1 | -1;
  qty: number;
}

/** A closed round trip of the chart symbol, on the chart's prices. */
export interface ClosedBracket {
  entryBar: number;
  exitBar: number;
  entryPrice: number;
  exitPrice: number;
  /** The producer's, null where it does not know. */
  ret: number | null;
  /** Bars held; null where it was opened before the first bar. */
  bars: number | null;
}

/** A round trip of the chart symbol; one still open at the feed's end closes at Infinity. */
interface Trade {
  side: number;
  /** Moments (`PreparedFeed.moment`). */
  openAt: number;
  closeAt: number;
  entryBar: number;
  exitBar: number;
  /** Opened before the first bar. */
  before: boolean;
  /** The stretch it is in (`PreparedFeed.ledgerStretch`). */
  stretch: number;
}

/** A prepared feed laid on one tape, for one chart symbol. */
export interface ReplayModel {
  prepared: PreparedFeed;
  tape: readonly TapeBar[];
  /** What is taken out of the bars' prices: `raw`, `split_adjusted` or `dividend_adjusted`, as the server says; read as split-adjusted unsaid. */
  priceTreatment: string | undefined;
  /** The chart symbol's index in `feed.symbols`; -1 when the feed never held it. */
  symbol: number;
  /** Seconds after midnight, on the chart's clock, that the chart symbol's regular session closes, which ends a bar (`barEnd`); null where unknown. */
  sessionClose: number | null;
  /** Tape indexes of the window's first and last bar. */
  lo: number;
  hi: number;
  /** No bar of the tape falls in the feed's window: nothing to replay. */
  empty: boolean;
  /** Tape indexes of each stretch's first and last bar, as `lo` and `hi` are the window's; empty without `stretches`. */
  stretchLo: Int32Array;
  stretchHi: Int32Array;
  /** The bar each fill and ledger row is visible from; the tape's length for one past its last bar. */
  fillBar: Int32Array;
  ledgerBar: Int32Array;
  /** Whether each ledger row's bar contains its time, rather than coming after it. */
  ledgerOnTime: Uint8Array;
  /** Per ledger row, whether the account's prices around it can be drawn on the chart's (`checkPrices`). */
  pricesFit: Uint8Array;
  /** The chart symbol's fills that have a bar to be drawn at, in time order, and their bars, for the trade jumps and counts. */
  fills: ReplayFill[];
  symbolFillBars: Int32Array;
  /** Moments of the chart symbol's fills and splits, those before the first bar too, in order, and the bars they show from: a row from before one is stale. */
  changedAt: Float64Array;
  changedBar: Int32Array;
  /** The chart symbol's round trips, by opening. */
  trades: Trade[];
  /** The closed ones that can be drawn, by the bar they close on, and those bars. */
  closed: ClosedBracket[];
  closedBars: Int32Array;
  /** Per stretch (one, of a feed without them), the first bar on which a closed trip is left out because its prices do not fit the chart's; Infinity for none. */
  leftOutFrom: number[];
}

function holdingOf({ prepared: { feed }, symbol }: Pick<ReplayModel, 'prepared' | 'symbol'>) {
  return symbol >= 0 ? feed.holdings?.[feed.symbols[symbol]] : undefined;
}

/** The index in `symbols` of the one naming `chartSymbol`'s instrument, both in the chart's spelling (`displaySpelling`); -1 when none does. */
export function feedSymbolIndex(symbols: readonly string[], chartSymbol: string): number {
  const canonical = displaySpelling(chartSymbol);
  return symbols.findIndex((s) => displaySpelling(s) === canonical);
}

/**
 * Whether `symbol` is known to trade on weekdays only: a listing on a venue
 * the app knows (`600519.SH`, `0700.HK`), a caret index family, or a US
 * listing as the chart's own daily dating reads one (`onUSTradeCalendar`).
 * A crypto or FX pair, a provider's instrument form (`ES=F`, `X:BTCUSD`) or
 * anything else may trade on a weekend, so its weekend bars are asked for.
 */
export function tradesWeekdaysOnly(symbol: string): boolean {
  if (venueLabelForSymbol(symbol) != null || isIndexFamilySpelling(symbol)) return true;
  // A suffix the app does not know is a venue it does not know: Riyadh (`.SR`) trades on Sundays.
  return onUSTradeCalendar(symbol) && (!symbol.includes('.') || usClassShare(symbol) != null || US_ISSUE.test(symbol));
}

/** What a US listing's suffix says it is, beside a class share: units, warrants, rights and preferreds. */
const US_ISSUE = /^[A-Z]+\.(U|UN|WS(\.[A-Z])?|WT|RT|PR(\.?[A-Z])?)$/;

/**
 * Seconds after midnight, on the chart's clock, that `symbol`'s regular
 * session closes, where a bar ends (`barEnd`): null where its venue has no
 * hours here, where it may trade around the clock (`tradesWeekdaysOnly`
 * false: a crypto or FX pair, whose day closes at midnight), or where the
 * chart is on another clock than the venue's (`chartTz`), where its hours do
 * not apply.
 */
export function sessionCloseFor(symbol: string, chartTz?: string): number | null {
  if (!tradesWeekdaysOnly(symbol)) return null;
  if (chartTz && chartTz !== timezoneForSymbol(symbol)) return null;
  const hours = regularHoursForSymbol(symbol);
  return hours?.length ? hours[hours.length - 1][1] * 60 : null;
}

/**
 * Whether a chart-clock time `t` is the end of the bar opening last before it
 * (`barEnd`), so a record stamped there, at its bar's end, is on time rather
 * than late. It is still visible from the bar after, the first that opens at
 * or after it.
 */
function closesBar(bed: Bed, t: number): boolean {
  if (bed.prepared.dated) return false;
  const b = barIndexAt(bed.tape, t);
  return b >= 0 && barEnd(bed, b) === t;
}

/**
 * A price of the chart symbol the account recorded at the moment `t`, on
 * the chart's bars: divided by the splits after `t`, or as it is where the bars
 * are `raw`, as traded too. The one conversion there is.
 */
function onChart({ prepared: { feed, moment }, symbol, priceTreatment }: Pick<ReplayModel, 'prepared' | 'symbol' | 'priceTreatment'>, price: number, t: number): number {
  const splits = priceTreatment === 'raw' ? undefined : feed.splits;
  return splits ? splits.time.reduce((p, at, i) => (splits.symbol[i] === symbol && moment(at) > t ? p / splits.ratio[i] : p), price) : price;
}

/** How far outside its bar's low and high a mark may sit, as a share of each. */
const MARK_MARGIN = 0.1;
/** The same on bars with dividends taken out, which each dividend shifts by a little. */
const SAME_PRICES_MARGIN = 0.01;

/** The low and high of the bar a row shows on; of the whole date's bars where the row stands for its date. */
function rangeAt({ prepared, tape }: Pick<ReplayModel, 'prepared' | 'tape'>, b: number): { low: number; high: number } {
  let { low, high } = tape[b];
  if (prepared.dated) {
    const day = Math.floor(tape[b].time / DAY);
    for (let i = b - 1; i >= 0 && Math.floor(tape[i].time / DAY) === day; i--) {
      low = Math.min(low, tape[i].low);
      high = Math.max(high, tape[i].high);
    }
  }
  return { low, high };
}

/**
 * Whether the account's prices are on the chart's scale: `rows` around each
 * ledger row, `before` ahead of each stretch's first. A row whose bar contains its time says so by its mark, which must lie
 * within the bar; one that cannot be checked keeps the verdict before it, and
 * prices are taken as given until the first. A split after the feed was saved
 * fails here: its size is not guessed at, the lines are left out. Each
 * stretch is checked on its own, being another account.
 *
 * Bars with dividends taken out fit an account run on those same prices and
 * no other: one run on prices as traded drifts off them a dividend at a time,
 * too little at once to tell by a row. There every row has to fit closely, at
 * least one be checked, and the one verdict is every price's in the stretch,
 * `before` too.
 */
function checkPrices(laid: Pick<ReplayModel, 'prepared' | 'tape' | 'symbol' | 'priceTreatment' | 'ledgerBar' | 'ledgerOnTime'>): { rows: Uint8Array; before: boolean[] } {
  const mark = holdingOf(laid)?.mark;
  const whole = laid.priceTreatment === 'dividend_adjusted';
  const margin = whole ? SAME_PRICES_MARGIN : MARK_MARGIN;
  const { feed: { stretches }, ledgerStretch } = laid.prepared;
  const checks = Array.from({ length: stretches?.length ?? 1 }, () => ({ checked: 0, missed: 0, fits: 1 }));
  const rows = Uint8Array.from(laid.ledgerBar, (b, r) => {
    const check = checks[ledgerStretch[r]];
    const m = mark?.[r];
    if (m != null && laid.ledgerOnTime[r]) {
      const { low, high } = rangeAt(laid, b);
      const price = onChart(laid, m, laid.prepared.ledgerAt[r]);
      check.fits = price >= low - margin * Math.abs(low) && price <= high + margin * Math.abs(high) ? 1 : 0;
      check.checked++;
      check.missed += 1 - check.fits;
    }
    return check.fits;
  });
  const before = checks.map((c) => !whole || (c.checked > 0 && c.missed === 0));
  return { rows: whole ? rows.map((_, r) => (before[ledgerStretch[r]] ? 1 : 0)) : rows, before };
}

/**
 * The feed laid on `tape` for `chartSymbol`. `sessionClose` is when the chart
 * symbol's regular session closes on the chart's clock (`sessionCloseFor`),
 * where a bar ends (`barEnd`); `priceTreatment` is what is taken out of the bars' prices.
 */
export function layFeed(
  prepared: PreparedFeed, tape: readonly TapeBar[], chartSymbol: string, sessionClose: number | null = sessionCloseFor(chartSymbol), priceTreatment?: string,
): ReplayModel {
  const { feed, clock, moment, past } = prepared;
  const n = tape.length;
  const bed: Bed = { prepared, tape, sessionClose };
  const symbol = feedSymbolIndex(feed.symbols, chartSymbol);
  const fillBar = visibleBars(bed, prepared.fillTime);
  const ledgerBar = visibleBars(bed, prepared.ledgerTime);
  const ledgerOnTime = Uint8Array.from(ledgerBar, (b, r) => (holds(bed, b, prepared.ledgerTime[r]) ? 1 : 0));
  const laid = { prepared, tape, priceTreatment, symbol, ledgerBar, ledgerOnTime };
  const { rows: pricesFit, before: fitBefore } = checkPrices(laid);
  const first = visibleBar(bed, prepared.start);
  const last = barIndexAt(tape, prepared.end);
  const lo = Math.max(0, Math.min(n - 1, first));
  const hi = Math.max(lo, Math.min(n - 1, last));
  const stretches = feed.stretches ?? [];
  const stretchOf = stretchFinder(feed);
  const stretchLo = Int32Array.from(stretches, (s) => visibleBar(bed, clock(s.start)));
  const stretchHi = Int32Array.from(stretches, (s) => barIndexAt(tape, clock(s.end)));
  // What was over before the first bar has no bar to be drawn at.
  const over = (t: number) => t < tape[0].time;
  const fills: ReplayFill[] = [];
  const changes: { bar: number; at: number }[] = [];
  fillBar.forEach((bar, k) => {
    const qty = feed.fills.qty[k];
    if (feed.fills.symbol[k] !== symbol || qty === 0) return;
    changes.push({ bar, at: prepared.fillAt[k] });
    if (!over(prepared.fillTime[k])) fills.push({ bar, side: qty > 0 ? 1 : -1, qty: Math.abs(qty) });
  });
  feed.splits?.time.forEach((t, i) => {
    // One after the end is there for the bars' adjustment; the account has not lived through it.
    if (feed.splits!.symbol[i] === symbol && !past(t)) changes.push({ bar: visibleBar(bed, clock(t)), at: moment(t) });
  });
  changes.sort((a, b) => a.at - b.at);

  // The verdict of stretch `k`'s last row by the moment `t`.
  const fitsAt = (t: number, k: number) => {
    const row = lastAtOrBelow(prepared.ledgerAt, t);
    return row < 0 || prepared.ledgerStretch[row] !== k ? fitBefore[k] : pricesFit[row] !== 0;
  };
  const trades: Trade[] = [];
  const closed: ClosedBracket[] = [];
  const leftOutFrom: number[] = fitBefore.map(() => Infinity);
  const { symbol: of = [], openTime = [], closeTime = [], side = [], entry = [], exit = [], ret = [] } = feed.trades ?? {};
  of.forEach((s, i) => {
    if (s !== symbol || past(openTime[i])) return;
    const opened = clock(openTime[i]);
    const close = closeTime[i];
    // One that closes after the window is open all through it, as one still open is.
    const closes = close != null && !past(close) ? clock(close) : Infinity;
    const entryBar = visibleBar(bed, opened);
    const exitBar = closes < Infinity ? visibleBar(bed, closes) : n;
    const openAt = moment(openTime[i]);
    const closeAt = closes < Infinity ? moment(close!) : Infinity;
    const stretch = stretchOf(openTime[i]);
    trades.push({ side: side[i], openAt, closeAt, entryBar, exitBar, before: over(opened), stretch });
    const [into, out] = [entry[i], exit[i]];
    if (exitBar >= n || over(closes) || into == null || out == null) return;
    if (!fitsAt(openAt, stretch) || !fitsAt(closeAt, stretch)) {
      leftOutFrom[stretch] = Math.min(leftOutFrom[stretch], exitBar);
      return;
    }
    closed.push({
      entryBar, exitBar, entryPrice: onChart(laid, into, openAt), exitPrice: onChart(laid, out, closeAt), ret: ret[i],
      bars: over(opened) ? null : exitBar - entryBar,
    });
  });
  closed.sort((a, b) => a.exitBar - b.exitBar);
  return {
    ...laid, sessionClose, lo, hi, empty: first > last, stretchLo, stretchHi, fillBar, pricesFit, fills, trades, closed, leftOutFrom,
    symbolFillBars: Int32Array.from(fills, (f) => f.bar),
    changedAt: Float64Array.from(changes, (c) => c.at),
    changedBar: Int32Array.from(changes, (c) => c.bar),
    closedBars: Int32Array.from(closed, (c) => c.exitBar),
  };
}

/**
 * The ledger row the playhead reads at bar `idx`: the last one visible by it;
 * -1 before the first. With stretches, only a row of the stretch the bar is
 * in (`stretchAt`), so a gap shows no account and one begun with no record
 * yet shows none of the last one's.
 */
function ledgerRowAt(model: ReplayModel, idx: number): number {
  const row = lastAtOrBelow(model.ledgerBar, idx);
  if (row < 0 || !model.stretchHi.length) return row;
  const k = stretchAt(model, idx);
  return k >= 0 && model.prepared.ledgerStretch[row] === k ? row : -1;
}

/**
 * The stretch whose bars hold bar `idx`: where a coarse bar holds the end of
 * one and the start of the next, the next, the one the bar ends in. -1 in a
 * gap, outside them all, or in a feed without `stretches`.
 */
export function stretchAt(model: ReplayModel, idx: number): number {
  const k = lastAtOrBelow(model.stretchLo, idx);
  return k >= 0 && idx <= model.stretchHi[k] ? k : -1;
}

/** The account at the playhead, every figure from one ledger row, null where the producer does not know it. */
export interface ReplayReadout {
  equity: number;
  /** Since the first ledger row of its stretch; the share null where that row held nothing. */
  change: number;
  changePct: number | null;
  cash: number | null;
  realized: number | null;
  /** Undefined where the account has no such figure at all, null where it is unknown here. */
  income: number | null | undefined;
  /** The chart symbol's position; null when the holdings leave the symbol out. */
  position: {
    /** Signed: + long, - short. */
    qty: number;
    /** As the account recorded it. */
    avgCost: number | null;
    /** On the chart's prices; null where those cannot be told (`pricesOff`). */
    chartCost: number | null;
    unrealized: number | null;
  } | null;
  /** From the running peak, at or below zero. */
  drawdown: number;
  /**
   * Chart-clock time of the row, unless it is current at the bar: its time
   * inside the bar, and no later fill, or split of the chart symbol, showing.
   * Format it by the feed's interval.
   */
  asOf: number | null;
  /** The account's prices cannot be placed on the chart's, here or at a trip closed by here, so lines are left out. */
  pricesOff: boolean;
  /** The row is provisional (`ReplayFeed.open`): priced, not settled. */
  provisional?: true;
}

/** Whether a fill or split of the chart symbol after ledger row `row` shows by bar `idx`. */
function changedAfter(model: ReplayModel, row: number, idx: number): boolean {
  return model.changedAt[lastAtOrBelow(model.changedBar, idx)] > model.prepared.ledgerAt[row];
}

/** What the account stood at by bar `idx`, from the last ledger row visible there; null before the first. */
export function readoutAt(model: ReplayModel, idx: number): ReplayReadout | null {
  const row = ledgerRowAt(model, idx);
  if (row < 0) return null;
  const { feed: { ledger }, peak, ledgerTime, ledgerAt, fillAt, ledgerStretch, firstRow } = model.prepared;
  const equity = ledger.equity[row];
  const first = ledger.equity[firstRow[ledgerStretch[row]]];
  const holding = holdingOf(model);
  const avgCost = holding?.avgCost?.[row] ?? null;
  const fits = model.pricesFit[row] !== 0;
  const lastFill = lastAtOrBelow(model.fillBar, idx);
  const current = model.ledgerBar[row] === idx && !!model.ledgerOnTime[row]
    && !(lastFill >= 0 && fillAt[lastFill] > ledgerAt[row]) && !changedAfter(model, row, idx);
  return {
    equity,
    change: equity - first,
    changePct: first > 0 ? equity / first - 1 : null,
    cash: ledger.cash?.[row] ?? null,
    realized: ledger.realized?.[row] ?? null,
    income: ledger.income && ledger.income[row],
    position: holding ? {
      qty: holding.qty[row],
      avgCost,
      chartCost: avgCost != null && fits ? onChart(model, avgCost, ledgerAt[row]) : null,
      unrealized: holding.unrealized?.[row] ?? null,
    } : null,
    drawdown: peak[row] > 0 ? Math.min(0, equity / peak[row] - 1) : 0,
    asOf: current ? null : ledgerTime[row],
    pricesOff: (!fits && avgCost != null && holding?.qty[row] !== 0) || idx >= model.leftOutFrom[ledgerStretch[row]],
    provisional: model.prepared.provisional(row) || undefined,
  };
}

/** An open position in the chart symbol, at its average cost on the chart's prices. */
export interface OpenBracket {
  side: 1 | -1;
  qty: number;
  price: number;
  /** The producer's as of the row, null where it does not know. */
  ret: number | null;
  /** Bars held; null where it was opened before the first bar. */
  bars: number | null;
}

/**
 * The position open at bar `idx`, from the row the readout shows and the open
 * trade that covers the row. Null when flat, when the cost is unknown or does
 * not fit the chart, when no trade covers the row, and once that trade shows
 * as closed, or a later fill or split of the symbol does, though the row be
 * from before.
 */
export function openBracketAt(model: ReplayModel, idx: number): OpenBracket | null {
  const { position } = readoutAt(model, idx) ?? {};
  if (!position || position.qty === 0 || position.chartCost == null) return null;
  const row = ledgerRowAt(model, idx);
  const at = model.prepared.ledgerAt[row];
  if (changedAfter(model, row, idx)) return null;
  const side = position.qty > 0 ? 1 : -1;
  // Round trips of one symbol do not overlap, so the last opened by the row is the one it could be in;
  // one still open where its account stopped is not the next account's.
  const trade = model.trades.findLast((t) => t.openAt <= at);
  if (!trade || trade.stretch !== model.prepared.ledgerStretch[row] || trade.side !== side || trade.closeAt <= at || trade.exitBar <= idx) return null;
  return {
    side, qty: Math.abs(position.qty), price: position.chartCost, ret: holdingOf(model)?.ret?.[row] ?? null,
    bars: trade.before ? null : idx - trade.entryBar,
  };
}

/** How many of the chart symbol's drawn round trips (`closed`) have closed by bar `idx`. */
export function closedCountAt(model: ReplayModel, idx: number): number {
  return lastAtOrBelow(model.closedBars, idx) + 1;
}

/** How a fill marker looks: the side colours and its label. */
export interface FillMarkerLook {
  up: string;
  down: string;
  label(fill: ReplayFill): string;
}

/**
 * A marker per fill of the chart symbol on the tape, in time order, built once
 * per model and look, each at the bar the fill is visible from: the markers in
 * by bar `idx` are the first `fillCountAt(model, idx)` of them.
 */
export function fillMarkers(model: ReplayModel, look: FillMarkerLook): SeriesMarker<Time>[] {
  return model.fills.filter((f) => f.bar < model.tape.length).map((f) => ({
    time: model.tape[f.bar].time as Time,
    position: f.side > 0 ? 'belowBar' : 'aboveBar',
    shape: f.side > 0 ? 'arrowUp' : 'arrowDown',
    color: f.side > 0 ? look.up : look.down,
    text: look.label(f),
  }));
}

/** Bars a marker's label needs to itself at the zoom a replay opens on. */
const LABEL_BARS = 10;

/**
 * The first `count` of a model's `markers` (`fillMarkers`), with labels only
 * where they have room, as an account that rebalances daily would print them
 * over each other. On each side, buys below and sells above, the newest keeps
 * its label and so does each one far enough from both the label before it and
 * the newest: worked out from the past alone, so a label neither jumps about
 * nor tells of a trade to come. A `narrow` chart, whose bars are closer, has
 * room for the newest alone.
 */
export function shownMarkers(model: ReplayModel, markers: readonly SeriesMarker<Time>[], count: number, narrow = false): SeriesMarker<Time>[] {
  const newest = new Map<number, number>();
  for (let i = count - 1; i >= 0 && newest.size < 2; i--) if (!newest.has(model.fills[i].side)) newest.set(model.fills[i].side, i);
  const labelled = new Map<number, number>();
  return markers.slice(0, count).map((marker, i) => {
    const { bar, side } = model.fills[i];
    const last = newest.get(side)!;
    const room = bar - (labelled.get(side) ?? -Infinity) >= LABEL_BARS;
    if (room) labelled.set(side, bar);
    return i === last || (!narrow && room && model.fills[last].bar - bar >= LABEL_BARS) ? marker : { ...marker, text: '' };
  });
}

/** How many of the chart symbol's fills are in by bar `idx`; one past the last bar never is. */
export function fillCountAt(model: ReplayModel, idx: number): number {
  return lastAtOrBelow(model.symbolFillBars, idx) + 1;
}

/**
 * The bar of the chart symbol's next fill after `idx` (or the last before
 * it), within the replay's window (`lo` to `hi`), which is as far as the
 * playhead goes; null when there is none there.
 */
export function tradeBarFrom(model: ReplayModel, idx: number, dir: 1 | -1): number | null {
  const bars = model.symbolFillBars;
  if (dir > 0) {
    const k = lastAtOrBelow(bars, idx) + 1;
    return k < bars.length && bars[k] <= model.hi ? bars[k] : null;
  }
  const k = lastAtOrBelow(bars, idx - 1);
  return k >= 0 && bars[k] >= model.lo ? bars[k] : null;
}

/** A stretch on the timeline: its first and last bar, its label and tone. */
export interface TimelineBand {
  lo: number;
  hi: number;
  label: string;
  muted: boolean;
}

/** What the timeline draws: drawdown per ledger row, a tick per fill and a band per stretch, by tape index; none for a fill before the first bar. */
export interface TimelineMarks {
  ddBar: Int32Array;
  dd: Float64Array;
  /** The stretch each row is of (`PreparedFeed.ledgerStretch`). */
  ddStretch: Int32Array;
  fillBar: Int32Array;
  fillSide: Int8Array;
  /** The fill is in the chart symbol. */
  fillMine: Uint8Array;
  /** Absent for a feed without `stretches`. */
  bands?: TimelineBand[];
}

export function timelineMarks(model: ReplayModel): TimelineMarks {
  const { feed, peak } = model.prepared;
  const n = model.ledgerBar.length;
  const dd = new Float64Array(n);
  for (let r = 0; r < n; r++) dd[r] = peak[r] > 0 ? Math.min(0, feed.ledger.equity[r] / peak[r] - 1) : 0;
  const skip = model.prepared.fillTime.findIndex((t) => t >= model.tape[0].time);
  const fillBar = skip < 0 ? new Int32Array(0) : model.fillBar.subarray(skip);
  const m = fillBar.length;
  const fillSide = new Int8Array(m);
  const fillMine = new Uint8Array(m);
  for (let k = 0; k < m; k++) {
    fillSide[k] = feed.fills.qty[skip + k] >= 0 ? 1 : -1;
    fillMine[k] = feed.fills.symbol[skip + k] === model.symbol ? 1 : 0;
  }
  const bands = feed.stretches?.map((s, k) => ({ lo: model.stretchLo[k], hi: model.stretchHi[k], label: s.label, muted: !!s.muted }));
  return { ddBar: model.ledgerBar, dd, ddStretch: model.prepared.ledgerStretch, fillBar, fillSide, fillMine, ...(bands && { bands }) };
}

/**
 * Whether `tape` holds the feed's window with lookback before it: the bars
 * from `REPLAY_LOOKBACK_BARS` before its start through its end. Its last bar
 * may open up to an interval before the end.
 */
export function tapeCovers(tape: readonly TapeBar[], prepared: PreparedFeed, intervalSeconds: number): boolean {
  if (!tape.length) return false;
  const start = barIndexAt(tape, prepared.start);
  return start >= REPLAY_LOOKBACK_BARS && tape[tape.length - 1].time >= prepared.end - intervalSeconds;
}

// ── Coverage ──

/**
 * Where the feed's window has account records the bars cannot show on time,
 * for the readout's footnote. A record is a fill of the chart symbol, or a
 * ledger row with a figure the readout shows that the row before it did not
 * have: one that repeats its predecessor, as a producer writing a row per
 * calendar day sends over a weekend, has nothing to show late. A fill before
 * the first bar has nowhere to show, late or not, and stands in the rows. One stamped at
 * a bar's end (`closesBar`), as a producer stamping its bars' ends does, is on
 * time.
 *
 * It counts records, not sessions: telling a missing session from a holiday
 * takes the venue's calendar, which the chart does not have.
 */
export interface CoverageNote {
  /** Records in the window no bar contains, each shown at the first bar after it; chart-clock times of the first and last. */
  late: { count: number; from: number; to: number } | null;
  /** Records in the window after the replay's last bar (`hi`), which never show; `after` is that bar's time. */
  past: { count: number; after: number } | null;
  /** Fills and ledger rows after the feed's own `end`, left out of everything (`PreparedFeed.beyond`); `end` on the chart's clock. */
  beyond: { count: number; end: number } | null;
}

/** The window's records the bars cannot show on time (`CoverageNote`); null when there are none. */
export function coverageNote(model: ReplayModel): CoverageNote | null {
  const { prepared, tape } = model;
  const { feed, ledgerTime, fillTime, start, end, beyond } = prepared;
  const n = tape.length;
  if (!n) return null;
  let lateCount = 0;
  let from = Infinity;
  let to = -Infinity;
  let pastCount = 0;
  const count = (t: number, bar: number, onTime: boolean) => {
    if (t < start || t > end) return;
    if (bar > model.hi) pastCount++;
    else if (!onTime && !closesBar(model, t)) {
      lateCount++;
      from = Math.min(from, t);
      to = Math.max(to, t);
    }
  };
  fillTime.forEach((t, k) => {
    if (feed.fills.symbol[k] === model.symbol && feed.fills.qty[k] !== 0 && t >= tape[0].time) count(t, model.fillBar[k], holds(model, model.fillBar[k], t));
  });
  const { equity, cash, realized, income } = feed.ledger;
  const { qty, avgCost, unrealized, ret } = holdingOf(model) ?? {};
  const shown = [equity, cash, realized, income, qty, avgCost, unrealized, ret];
  ledgerTime.forEach((t, r) => {
    if (r === 0 || shown.some((col) => col && col[r] !== col[r - 1])) count(t, model.ledgerBar[r], !!model.ledgerOnTime[r]);
  });
  if (!lateCount && !pastCount && !beyond) return null;
  return {
    late: lateCount ? { count: lateCount, from, to } : null,
    past: pastCount ? { count: pastCount, after: tape[model.hi].time } : null,
    beyond: beyond ? { count: beyond, end } : null,
  };
}

// ── The quote ──

/** A bar's own figures, the quote a replay shows for the bar the playhead is on. */
export interface QuoteBar extends TapeBar {
  open: number;
  volume?: number | null;
}

export interface ReplayQuote {
  bar: QuoteBar;
  /** The close of the session before the bar's, which the change is measured against. */
  prevClose: number | null;
  /** High and low over the year to the bar; null when the bars do not reach back a year, or are intraday. */
  high52: number | null;
  low52: number | null;
}

const YEAR = 365 * DAY;

/**
 * The quote as of bar `idx`: the bar, the close of the session before and the
 * 52-week range over the bars at or before it. A daily bar's session before is
 * the bar before; an intraday one's is in `closes` (`previousCloses`). A minute
 * replay carries days of bars, not a year, so its range is left out rather
 * than guessed short.
 */
export function quoteAt(tape: readonly QuoteBar[], idx: number, interval: string, closes?: readonly (number | null)[] | null): ReplayQuote | null {
  const bar = tape[idx];
  if (!bar) return null;
  const prevClose = isDailyInterval(interval) ? tape[idx - 1]?.close ?? null : closes?.[idx] ?? null;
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
