import { INTERVALS } from '@/lib/bars/chartConstants';
import { displaySpelling } from '@/lib/bars/exchanges';
import { loadTabFeed, TabFeedNotFound, TabSourceMissing, type TabFeedAsk } from '@/lib/tabSources';
import type { OfferedPacks } from '@/packs/offered';
import { CHART_TAB } from '../chat/chartTabName';
import { feedMoment, stretchFinder } from './replayModel';

/** The bar sizes an account may be run at: the chart's intervals (`INTERVALS`). */
export type ReplayInterval = '1min' | '5min' | '15min' | '30min' | '1hour' | '4hour' | '1day';

/**
 * One account replayed on the price chart, as a backtest or a paper account
 * recorded it. The producer sends finished figures; the chart shows the latest
 * ones at or before the playhead and works out no position, P&L or split of
 * its own.
 *
 * Tables hold one array per field, all of one length. Every time column is
 * epoch seconds, UTC, from 1970 up to 2100 (never milliseconds), sorted
 * ascending with ties allowed, except `trades.closeTime`, which follows its
 * row. Null, or an absent optional column, means unknown and reads as unknown:
 * never send 0 or a guess for it. `validateReplayFeed` refuses a feed that
 * breaks the shape; fields not named here are ignored.
 *
 * When a record shows: from the bar that contains its time, or, where none
 * does (a night, a weekend, a missing bar), from the first bar that opens
 * after it, never from an earlier one; past the chart's last bar it is not
 * shown. A bar contains [open, end), its end the earliest of its open plus
 * the chart's interval, the next bar's open and, for a listing on its own
 * clock, the venue's regular close: a US hour bar opening at 15:30 ends at
 * 16:00. The chart does not know early closes. A daily feed's
 * (`interval: '1day'`) times are UTC dates instead, whatever hour they carry:
 * that date's bar on a daily chart, the date's last bar on an intraday one.
 * An intraday chart on its venue's wall clock has the hour repeated when
 * clocks go back once, so records of its second pass show at that hour's end;
 * which of two came first is still told by their UTC times.
 *
 * Fills, rows and trades after `end` are left out; those before `start` count,
 * as the history the window opens on. The chart shows some 200 bars before
 * `start`: a fill, or a trade closed, before the first of them is not drawn.
 *
 * Symbols are read in the chart's own spelling of a ticker (`700.HK` is
 * `0700.HK`, `BRK.B` is `BRK-B`); two names of one instrument are refused.
 *
 * Prices and quantities are as the account recorded them at that time. An
 * account that lived through a split on unadjusted prices declares it in
 * `splits`, and the chart divides the prices before it where its own bars are
 * split-adjusted; one run on split-adjusted prices declares none. Where the
 * chart's bars have dividends taken out too, prices as traded drift off them,
 * so lines are drawn only when at least one `mark` could be checked and every
 * one checked is within 1% of its bar's low and high, or in a daily feed its
 * whole date's.
 *
 * A feed may carry several accounts one after another (`stretches`), such as
 * a backtest and then a paper account that began later with other cash, and
 * its last account may still be going on (`open`).
 */
export interface ReplayFeed {
  /** What is being replayed, shown over the readout: "Run #12 · SMA 10/30". */
  title: string;
  /** The bar size the account was run at; the chart switches to it. */
  interval: ReplayInterval;
  /** ISO 4217 code of the account's money; absent, it carries no currency. Prices per unit are in the listing's own, as the chart quotes it (pounds for London, not pence). */
  currency?: string;
  /** The replay window, both ends inclusive (by date for a daily feed). */
  start: number;
  end: number;
  /**
   * The accounts the window holds, one after another: ascending, disjoint and
   * inside `start` to `end`, both ends inclusive like the window's. Between
   * two there is no account. Every fill, ledger row and trade up to `end`
   * lies in one, and no round trip crosses from one to the next. A stretch's
   * first ledger row is its baseline: its change, peak and drawdown start
   * there. Absent, the feed is one account, with history before `start`.
   */
  stretches?: ReplayStretch[];
  /**
   * The last account still goes on, so `end` moves and the newest records may
   * still change. A source sending this is asked again every `refresh`
   * seconds; what it answers replaces the feed in place when it is the same
   * account brought up to date (`continuesFeed` in `replayModel`): the same
   * interval, start and stretch starts, so a feed keeps those for its life.
   */
  open?: {
    /** Records from here on are provisional: priced, not settled. */
    since: number;
    /** When they were priced. */
    asOf: number;
    /** Seconds until it is worth asking again: from 1 to a day (86400). */
    refresh: number;
  };
  /** Chart symbols the feed covers, most traded first. The `symbol` columns index into it, and `holdings` is keyed by these names exactly as written. */
  symbols: string[];
  /**
   * What was traded: the markers, trade jumps and timeline ticks. No figure is
   * worked out from them, but once a fill, or a split of the chart's symbol,
   * shows that is later than the ledger row the chart reads, the readout says
   * as of when its figures are, and one of the chart's symbol takes the open
   * line away until a row includes it. The timeline covers the whole window,
   * trades and drawdown past the playhead included, to pick a moment from.
   */
  fills: {
    time: number[];
    symbol: number[];
    /** Signed: + buys, - sells. */
    qty: number[];
  };
  /**
   * The account, one row per point in time. Give it a row wherever a fill or a
   * split lands, already including it: between rows the chart shows the last
   * one, saying as of when, and brings nothing forward: a position's line goes
   * at a fill or split of its symbol the row does not include. Say in `notes`
   * where it is thinner than that.
   */
  ledger: {
    time: number[];
    equity: number[];
    cash?: (number | null)[];
    /** Cumulative since the feed's first record, or its stretch's, after every fee paid so far. */
    realized?: (number | null)[];
    /**
     * Cumulative like `realized`: what the account got or paid that is no
     * trade, such as dividends less their tax, interest and borrowing fees;
     * below 0 once it has paid more. Dividends count from the row whose
     * `equity` has them, so that a change in equity is the change in
     * `realized`, `income` and every holding's `unrealized`. Leave it out
     * where there was none: the readout then has no line for it.
     */
    income?: (number | null)[];
  };
  /** Per symbol, one row per ledger row. A symbol left out has no position shown. */
  holdings?: Record<string, {
    /** Signed: + long, - short. */
    qty: number[];
    /** Per unit, before fees. Drawn as a line from the bar the open trade in `trades` starts on; without that trade there are the figures and no line. */
    avgCost?: (number | null)[];
    /** Account money, at the producer's own mark. */
    unrealized?: (number | null)[];
    /** The open position's return before fees, a fraction, positive when it is ahead on either side. */
    ret?: (number | null)[];
    /**
     * The symbol's price at the row's time, never drawn: one well outside the
     * chart's bar says the two are on different scales, and no line is drawn
     * there. Send it: it is all that catches a split after the feed was made.
     */
    mark?: (number | null)[];
  }>;
  /**
   * Round trips, flat to flat, sorted by `openTime`; null in the closing
   * columns (`closeTime`, `exit`, `ret`) while one is open. One drawn at the
   * playhead shows as closed only once its `closeTime` does.
   */
  trades?: {
    symbol: number[];
    openTime: number[];
    closeTime: (number | null)[];
    /** 1 long, -1 short. */
    side: number[];
    /** Average price in, on the prices in force at `openTime`. */
    entry: (number | null)[];
    /** Average price out, on the prices in force at `closeTime`. */
    exit: (number | null)[];
    /** A fraction, after fees, positive when it made money. */
    ret: (number | null)[];
  };
  /**
   * Share splits the account went through; a record at or after `time` is
   * already on the new shares. `ratio` is new shares per old: 4 for a 4:1
   * split, 0.1 for a 1:10 reverse split. Send one after `end` as well: the
   * chart's bars are adjusted for it.
   */
  splits?: { symbol: number[]; time: number[]; ratio: number[] };
  /** What the producer left out or thinned, shown as a footnote. */
  notes?: string[];
}

/** One account of a feed that holds several (`ReplayFeed.stretches`). */
export interface ReplayStretch {
  /** What the account is, on the timeline and in the readout: "Backtest", "Paper". */
  label: string;
  start: number;
  end: number;
  /** Drawn in a quieter tone, for an account that stands behind the others, such as a simulation. */
  muted?: true;
}

/** A source answered with something that is not a `ReplayFeed`; `problem` names the first thing wrong. */
export class ReplayFeedInvalid extends Error {
  override name = 'ReplayFeedInvalid';
  constructor(readonly problem: string) {
    super(`Replay feed is malformed: ${problem}`);
  }
}

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
const isFiniteNumber = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);

/**
 * The latest time a feed may carry, 2100-01-01 in epoch seconds. A time in
 * milliseconds (or any number past this) is a unit mistake, and the chart's
 * own date arithmetic would turn it into an invalid date.
 */
export const MAX_REPLAY_TIME = 4102444800;
const timeProblem = (v: number): string | null =>
  v >= 0 && v <= MAX_REPLAY_TIME ? null : `is ${v}, not epoch seconds from 1970 to 2100`;

/** Problems of one columnar table, by its columns' names; the first column sets the length. */
function tableProblem(
  table: unknown, name: string, columns: Record<string, { required?: boolean; nullable?: boolean; sorted?: boolean; check?: (v: number) => string | null }>,
  length?: { rows: number; of: string },
): string | null {
  if (!isRecord(table)) return `${name} is missing`;
  let rows = length?.rows;
  for (const [key, rule] of Object.entries(columns)) {
    const col = table[key];
    const path = `${name}.${key}`;
    if (col === undefined && !rule.required) continue;
    if (!Array.isArray(col)) return `${path} is missing`;
    if (rows === undefined) rows = col.length;
    else if (col.length !== rows) return `${path} has ${col.length} rows, ${length ? length.of : `${name}.${Object.keys(columns)[0]}`} ${rows}`;
    for (let i = 0; i < col.length; i++) {
      const v: unknown = col[i];
      if (v === null && rule.nullable) continue;
      if (!isFiniteNumber(v)) return `${path}[${i}] is not a finite number`;
      if (rule.sorted && i > 0 && v < (col[i - 1] as number)) return `${path} is not sorted at row ${i}`;
      const wrong = rule.check?.(v);
      if (wrong) return `${path}[${i}] ${wrong}`;
    }
  }
  return null;
}

/** The first way `value` is not a `ReplayFeed`, or null when it is one. */
function feedProblem(value: unknown): string | null {
  if (!isRecord(value)) return 'not an object';
  if (typeof value.title !== 'string') return 'title is not a string';
  if (!INTERVALS.some(({ key }) => key === value.interval)) return `interval ${JSON.stringify(value.interval)} is not a chart interval`;
  if (value.currency !== undefined && typeof value.currency !== 'string') return 'currency is not a string';
  if (!isFiniteNumber(value.start)) return 'start is not a finite number';
  if (!isFiniteNumber(value.end)) return 'end is not a finite number';
  for (const key of ['start', 'end'] as const) {
    const wrong = timeProblem(value[key] as number);
    if (wrong) return `${key} ${wrong}`;
  }
  if (value.start > value.end) return 'start is after end';
  const { symbols } = value;
  if (!Array.isArray(symbols) || !symbols.every((s) => typeof s === 'string')) return 'symbols is not a list of strings';
  const named = new Map<string, number>();
  for (let i = 0; i < symbols.length; i++) {
    const key = displaySpelling(symbols[i]);
    const first = named.get(key);
    if (first !== undefined) return `symbols[${i}] ${JSON.stringify(symbols[i])} names the same symbol as symbols[${first}] ${JSON.stringify(symbols[first])}`;
    named.set(key, i);
  }
  const symbol = { required: true, check: (v: number) => (Number.isInteger(v) && v >= 0 && v < symbols.length ? null : `is ${v}, not an index into symbols (${symbols.length})`) };
  const time = { required: true, sorted: true, check: timeProblem };
  const tables = tableProblem(value.fills, 'fills', { time, symbol, qty: { required: true } })
    ?? tableProblem(value.ledger, 'ledger', { time, equity: { required: true }, cash: { nullable: true }, realized: { nullable: true }, income: { nullable: true } });
  if (tables) return tables;
  const rows = (value.ledger as { time: unknown[] }).time.length;
  if (value.holdings !== undefined) {
    if (!isRecord(value.holdings)) return 'holdings is not an object';
    for (const [name, holding] of Object.entries(value.holdings)) {
      // Keys are the names as written: another spelling of one is not looked up by it.
      if (!symbols.includes(name)) return `holdings.${name} is not a name in symbols`;
      const wrong = tableProblem(holding, `holdings.${name}`, {
        qty: { required: true }, avgCost: { nullable: true }, unrealized: { nullable: true }, ret: { nullable: true }, mark: { nullable: true },
      }, { rows, of: 'ledger.time' });
      if (wrong) return wrong;
    }
  }
  if (value.trades !== undefined) {
    const orNull = { required: true, nullable: true };
    const wrong = tableProblem(value.trades, 'trades', {
      openTime: time, symbol, closeTime: { ...orNull, check: timeProblem },
      side: { required: true, check: (v) => (v === 1 || v === -1 ? null : `is ${v}, not 1 or -1`) }, entry: orNull, exit: orNull, ret: orNull,
    });
    if (wrong) return wrong;
    const { openTime, closeTime, exit, ret } = value.trades as NonNullable<ReplayFeed['trades']>;
    for (let i = 0; i < openTime.length; i++) {
      const close = closeTime[i];
      if (close === null && exit[i] !== null) return `trades.exit[${i}] is ${exit[i]} on a trade with no closeTime`;
      if (close === null && ret[i] !== null) return `trades.ret[${i}] is ${ret[i]} on a trade with no closeTime`;
      if (close !== null && close < openTime[i]) return `trades.closeTime[${i}] is before its openTime`;
    }
  }
  if (value.splits !== undefined) {
    const wrong = tableProblem(value.splits, 'splits', {
      time, symbol, ratio: { required: true, check: (v) => (v > 0 ? null : `is ${v}, not above zero`) },
    });
    if (wrong) return wrong;
  }
  if (value.notes !== undefined && !(Array.isArray(value.notes) && value.notes.every((n) => typeof n === 'string'))) {
    return 'notes is not a list of strings';
  }
  return stretchesProblem(value as unknown as ReplayFeed & Record<string, unknown>) ?? openProblem(value.open);
}

/** The first way a feed's `stretches` break their contract, the shape of the rest already checked. */
function stretchesProblem(feed: ReplayFeed & Record<string, unknown>): string | null {
  const stretches: unknown = feed.stretches;
  if (stretches === undefined) return null;
  if (!Array.isArray(stretches)) return 'stretches is not a list';
  // A daily feed's times are dates, so two stretches on one date overlap.
  const at = feedMoment(feed.interval);
  for (let i = 0; i < stretches.length; i++) {
    const s: unknown = stretches[i];
    const path = `stretches[${i}]`;
    if (!isRecord(s)) return `${path} is not an object`;
    if (typeof s.label !== 'string') return `${path}.label is not a string`;
    for (const key of ['start', 'end'] as const) {
      if (!isFiniteNumber(s[key])) return `${path}.${key} is not a finite number`;
      const wrong = timeProblem(s[key]);
      if (wrong) return `${path}.${key} ${wrong}`;
    }
    if (s.muted !== undefined && s.muted !== true) return `${path}.muted is not true`;
    const [from, to] = [at(s.start as number), at(s.end as number)];
    if (from > to) return `${path} starts after it ends`;
    if (from < at(feed.start) || to > at(feed.end)) return `${path} is not inside start to end`;
    if (i > 0 && from <= at((stretches[i - 1] as ReplayStretch).end)) return `${path} starts before stretches[${i - 1}] ends`;
  }
  const holding = stretchFinder(feed);
  /** Records after `end` are left out, so they need no stretch. */
  const past = (t: number) => at(t) > at(feed.end);
  const outside = (times: readonly number[], name: string) => {
    const i = times.findIndex((t) => !past(t) && holding(t) < 0);
    return i < 0 ? null : `${name}[${i}] is in no stretch`;
  };
  const problem = outside(feed.fills.time, 'fills.time') ?? outside(feed.ledger.time, 'ledger.time')
    ?? (feed.trades ? outside(feed.trades.openTime, 'trades.openTime') : null);
  if (problem || !feed.trades) return problem;
  const { openTime, closeTime } = feed.trades;
  for (let i = 0; i < openTime.length; i++) {
    const close = closeTime[i];
    if (close !== null && !past(close) && holding(close) !== holding(openTime[i])) {
      return `trades.closeTime[${i}] is in another stretch than its openTime`;
    }
  }
  return null;
}

/** The longest `open.refresh`, a day: a browser timer set weeks off overflows and goes off at once. */
const REFRESH_MOST = 86400;

function openProblem(open: unknown): string | null {
  if (open === undefined) return null;
  if (!isRecord(open)) return 'open is not an object';
  for (const key of ['since', 'asOf', 'refresh'] as const) {
    if (!isFiniteNumber(open[key])) return `open.${key} is not a finite number`;
  }
  for (const key of ['since', 'asOf'] as const) {
    const wrong = timeProblem(open[key] as number);
    if (wrong) return `open.${key} ${wrong}`;
  }
  const refresh = open.refresh as number;
  return refresh >= 1 && refresh <= REFRESH_MOST ? null : `open.refresh is ${refresh}, not 1 to ${REFRESH_MOST} seconds`;
}

/** `value` as a `ReplayFeed`, checked against its contract, or a `ReplayFeedInvalid` naming the first problem. */
export function validateReplayFeed(value: unknown): ReplayFeed {
  const problem = feedProblem(value);
  if (problem) throw new ReplayFeedInvalid(problem);
  return value as ReplayFeed;
}

/** Whether a failed feed load is worth asking again: not for a missing source or feed, nor a malformed one. */
export function replayFeedRetryable(error: unknown): boolean {
  return !(error instanceof TabSourceMissing || error instanceof TabFeedNotFound || error instanceof ReplayFeedInvalid);
}

/** The account an ask names, from the pack that serves it (`loadTabFeed`), checked by `validateReplayFeed`. */
export async function loadReplayFeed(
  ask: TabFeedAsk, opts?: { offered?: OfferedPacks; workspaceId?: string; signal?: AbortSignal },
): Promise<ReplayFeed> {
  return validateReplayFeed(await loadTabFeed(CHART_TAB, ask, opts));
}
