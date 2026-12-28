import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ChartBar } from '@/lib/bars';
import type { ReplayFeed } from '../replayFeed';

/**
 * The visibility rule end to end: a feed replayed through the session on bars
 * with holes in them, once on the chart's own bars (the live tape) and once
 * on a tape the session reads through a provider (the fetched tape). At every
 * bar of the window the readout and the markers hold exactly the account's
 * records whose time has come by the end of that bar, never a later one; the
 * readout's footnote says which records the bars could not show on time.
 */

const { fetchStockData } = vi.hoisted(() => ({ fetchStockData: vi.fn() }));
vi.mock('@/lib/bars', async (importOriginal) => ({ ...(await importOriginal<object>()), fetchStockData }));

import { ReplaySession, type ReplayHost } from '../ReplaySession';

const DAY = 86400;
const MIN = 60;

/** Chart-clock seconds of a wall-clock date and time: the venue's wall clock written as UTC. */
const wall = (date: string, time = '00:00') => Date.parse(`${date}T${time}:00Z`) / 1000;
const dateOf = (chartSeconds: number) => new Date(chartSeconds * 1000).toISOString().slice(0, 10);
const bar = (time: number, close = 100): ChartBar => ({ time, open: close, high: close, low: close, close, volume: 1 });

function dates(from: string, to: string, keep: (date: string) => boolean = () => true): string[] {
  const out: string[] = [];
  for (let t = wall(from); t <= wall(to); t += DAY) {
    const d = dateOf(t);
    if (keep(d)) out.push(d);
  }
  return out;
}
const weekday = (d: string) => ![0, 6].includes(new Date(`${d}T00:00:00Z`).getUTCDay());
/** One-minute bars of a date's regular hours, 09:30 through `last`. */
const minutes = (date: string, last = '15:59') => {
  const out: ChartBar[] = [];
  for (let t = wall(date, '09:30'); t <= wall(date, last); t += MIN) out.push(bar(t));
  return out;
};
const daily = (days: string[]) => days.map((d) => bar(wall(d)));

/** A record as the test reads it: its chart-clock time, and what it says. */
interface Fill { chart: number; qty: number }
interface Row { chart: number; equity: number; cash: number }

interface Scenario {
  symbol: string;
  interval: string;
  chartTz?: string;
  /** Hours the venue's clock is behind UTC over the scenario (no daylight saving change inside it). */
  behindUtc: number;
  /** Every bar the provider has, which the chart's own bars also are. */
  bars: ChartBar[];
  start: number;
  end: number;
  fills: Fill[];
  rows: Row[];
}

const isDaily = (s: Scenario) => s.interval === '1day';
/** A chart-clock time as the feed stamps it: UTC, and a daily record at the session's close, 21:00 UTC. */
const stamp = (s: Scenario, chart: number) => (isDaily(s) ? chart + 21 * 3600 : chart + s.behindUtc * 3600);

/** What the account holds at a ledger row: every fill up to it. */
const heldBy = (s: Scenario, row: Row) => s.fills.filter((f) => f.chart <= row.chart).reduce((q, f) => q + f.qty, 0);

function feedOf(s: Scenario): ReplayFeed {
  return {
    title: 'Run',
    interval: s.interval as ReplayFeed['interval'],
    start: stamp(s, s.start),
    end: stamp(s, s.end),
    symbols: [s.symbol],
    fills: {
      time: s.fills.map((f) => stamp(s, f.chart)), symbol: s.fills.map(() => 0),
      qty: s.fills.map((f) => f.qty),
    },
    ledger: { time: s.rows.map((r) => stamp(s, r.chart)), equity: s.rows.map((r) => r.equity), cash: s.rows.map((r) => r.cash) },
    holdings: { [s.symbol]: { qty: s.rows.map((r) => heldBy(s, r)) } },
  };
}

/** The provider answers a window with the bars whose chart date is in it. */
function serve(s: Scenario) {
  fetchStockData.mockImplementation(async (_s: string, _i: string, from: string, to: string) =>
    ({ data: s.bars.filter((b) => dateOf(b.time) >= from && dateOf(b.time) <= to) }));
}

const host: ReplayHost = { draw: () => {}, step: () => {}, sync: () => {}, restore: () => {} };
const sessions: ReplaySession[] = [];

/** `liveCovers`: the chart's own bars reach the window's end, so the live run reads no tape of its own. */
async function replay(s: Scenario, tape: 'live' | 'fetched', liveCovers = true) {
  serve(s);
  // The fetched run's chart has too few bars of its own to cover the window.
  const liveTape = { current: tape === 'live' ? s.bars : s.bars.slice(-3) };
  const session = new ReplaySession({ chart: { current: null }, series: { current: null }, liveTape });
  sessions.push(session);
  session.connect(host);
  session.setContext({ symbol: s.symbol, interval: s.interval, chartTz: s.chartTz });
  session.liveLoaded(undefined);
  session.setRequest({ account: 'run-12', feed: feedOf(s), status: 'ready', onExit: () => {} });
  await vi.waitFor(() => expect(session.getState().status).not.toBe('loading'));
  if (tape === 'fetched' || !liveCovers) expect(fetchStockData).toHaveBeenCalled();
  else expect(fetchStockData).not.toHaveBeenCalled();
  return session;
}

/**
 * At every bar of the window: the position, equity and cash are those of the
 * last row whose time has come by the bar's end (by its date on a daily
 * chart), and the markers those of the fills whose time has, and no others.
 */
function expectNoLeak(session: ReplaySession, s: Scenario) {
  const { lo, hi } = session.getState();
  expect(hi).toBeGreaterThanOrEqual(lo);
  for (let idx = lo; idx <= hi; idx++) {
    session.seek(idx);
    const state = session.getState();
    const open = state.time!;
    const come = (chart: number) => (isDaily(s) ? dateOf(chart) <= dateOf(open) : chart < open + MIN);
    const fills = s.fills.filter((f) => come(f.chart));
    const row = s.rows.filter((r) => come(r.chart)).at(-1);
    const at = `bar ${idx} (${new Date(open * 1000).toISOString()})`;
    if (!row) {
      expect(state.readout, at).toBeNull();
    } else {
      expect(state.readout, at).toMatchObject({ equity: row.equity, cash: row.cash });
      expect(state.readout!.position!.qty, at).toBe(heldBy(s, row));
    }
    const markers = session.getMarkers();
    expect(markers, at).toHaveLength(fills.length);
    for (const m of markers) expect(m.time as number, at).toBeLessThanOrEqual(open);
  }
}

/** The bar time each fill's marker is drawn at, the playhead on the window's last bar. */
function markerTimes(session: ReplaySession): number[] {
  session.seek(session.getState().hi);
  return session.getMarkers().map((m) => m.time as number);
}

beforeEach(() => fetchStockData.mockReset());
afterEach(() => {
  for (const s of sessions.splice(0)) s.dispose();
});

const TAPES = ['live', 'fetched'] as const;

describe.each(TAPES)('records the bars cannot show on time, on the %s tape', (tape) => {
  it('shows a 15:59 fill on a day whose minute bars stop at 10:00 at the next bar, never before', async () => {
    const s: Scenario = {
      symbol: 'AAPL', interval: '1min', behindUtc: 5,
      bars: [...minutes('2024-01-08'), ...minutes('2024-01-09', '10:00'), ...minutes('2024-01-10')],
      start: wall('2024-01-09', '09:30'), end: wall('2024-01-10', '15:59'),
      fills: [{ chart: wall('2024-01-09', '09:45'), qty: 10 }, { chart: wall('2024-01-09', '15:59'), qty: -10 }],
      rows: [
        { chart: wall('2024-01-09', '09:30'), equity: 1000, cash: 1000 },
        { chart: wall('2024-01-09', '15:59'), equity: 1010, cash: 1010 },
        { chart: wall('2024-01-10', '15:59'), equity: 1020, cash: 1020 },
      ],
    };
    const session = await replay(s, tape);
    expect(session.getState()).toMatchObject({ status: 'ready', coverage: { late: { count: 2, from: s.fills[1].chart, to: s.fills[1].chart }, past: null } });
    expectNoLeak(session, s);
    expect(markerTimes(session)).toEqual([wall('2024-01-09', '09:45'), wall('2024-01-10', '09:30')]);
  });

  it('ends an hour tape\'s 15:30 bar at the close: a 16:00 row shows next session unnoted, a 16:05 fill noted', async () => {
    const hours = (d: string) => ['09:30', '10:30', '11:30', '12:30', '13:30', '14:30', '15:30'].map((t) => bar(wall(d, t)));
    const s: Scenario = {
      symbol: 'AAPL', interval: '1hour', behindUtc: 5, bars: dates('2023-10-01', '2024-01-12', weekday).flatMap(hours),
      start: wall('2024-01-08', '09:30'), end: wall('2024-01-10', '15:59'),
      fills: [{ chart: wall('2024-01-08', '15:45'), qty: 10 }, { chart: wall('2024-01-08', '16:05'), qty: -10 }],
      rows: [{ chart: wall('2024-01-08', '09:30'), equity: 1000, cash: 1000 }, { chart: wall('2024-01-08', '16:00'), equity: 1010, cash: 1010 }],
    };
    const session = await replay(s, tape);
    const late = s.fills[1].chart;
    expect(session.getState().coverage).toEqual({ late: { count: 1, from: late, to: late }, past: null, beyond: null });
    expect(markerTimes(session)).toEqual([wall('2024-01-08', '15:30'), wall('2024-01-09', '09:30')]);
    const seekTo = (t: number) => {
      const { lo, hi } = session.getState();
      for (let idx = lo; idx <= hi; idx++) {
        session.seek(idx);
        if (session.getState().time === t) return;
      }
      throw new Error(`no bar at ${t}`);
    };
    seekTo(wall('2024-01-08', '15:30'));
    // The rows are at 09:30 and 16:00: each fill shows as a marker, and in the figures from the row after it.
    expect(session.getState().readout).toMatchObject({ equity: 1000, position: { qty: 0 }, asOf: s.rows[0].chart });
    seekTo(wall('2024-01-09', '09:30'));
    expect(session.getState().readout).toMatchObject({ equity: 1010, position: { qty: 10 }, asOf: s.rows[1].chart });
  });

  it('never shows what comes after the last bar, and says how much', async () => {
    const s: Scenario = {
      symbol: 'AAPL', interval: '1min', behindUtc: 5,
      bars: [...minutes('2024-01-08'), ...minutes('2024-01-09', '10:00')],
      start: wall('2024-01-09', '09:30'), end: wall('2024-01-10', '15:59'),
      fills: [{ chart: wall('2024-01-09', '09:45'), qty: 10 }, { chart: wall('2024-01-09', '15:59'), qty: -10 }],
      rows: [
        { chart: wall('2024-01-09', '09:30'), equity: 1000, cash: 1000 },
        { chart: wall('2024-01-09', '15:59'), equity: 1010, cash: 1010 },
        { chart: wall('2024-01-10', '15:59'), equity: 1020, cash: 1020 },
      ],
    };
    const session = await replay(s, tape, false);
    expect(session.getState()).toMatchObject({ status: 'ready', coverage: { late: null, past: { count: 3, after: wall('2024-01-09', '10:00') } } });
    expectNoLeak(session, s);
    expect(markerTimes(session)).toEqual([wall('2024-01-09', '09:45')]);
  });

  it('shows a Tuesday 08:00 fill at the 09:30 bar, not on Monday', async () => {
    const s: Scenario = {
      symbol: 'AAPL', interval: '1min', behindUtc: 5,
      bars: [...minutes('2024-01-05'), ...minutes('2024-01-08'), ...minutes('2024-01-09')],
      start: wall('2024-01-08', '09:30'), end: wall('2024-01-09', '15:59'),
      fills: [{ chart: wall('2024-01-09', '08:00'), qty: 5 }],
      rows: [
        { chart: wall('2024-01-08', '09:30'), equity: 1000, cash: 1000 },
        { chart: wall('2024-01-09', '08:00'), equity: 1000, cash: 500 },
      ],
    };
    const session = await replay(s, tape);
    expect(session.getState().coverage).toEqual({ late: { count: 2, from: s.fills[0].chart, to: s.fills[0].chart }, past: null, beyond: null });
    expectNoLeak(session, s);
    expect(markerTimes(session)).toEqual([wall('2024-01-09', '09:30')]);
  });

  it('shows a Tuesday ledger row and fill at Wednesday\'s bar where only Monday\'s and Wednesday\'s are there', async () => {
    const days = dates('2023-03-01', '2024-01-12', (d) => weekday(d) && d !== '2024-01-09');
    const s: Scenario = {
      symbol: 'AAPL', interval: '1day', behindUtc: 5, bars: daily(days),
      start: wall('2024-01-08'), end: wall('2024-01-12'),
      fills: [{ chart: wall('2024-01-09'), qty: 1 }],
      rows: ['2024-01-08', '2024-01-09', '2024-01-10', '2024-01-11', '2024-01-12'].map((d, i) => ({
        chart: wall(d), equity: [100, 110, 120, 120, 130][i], cash: [100, 50, 50, 50, 50][i],
      })),
    };
    const session = await replay(s, tape);
    expect(session.getState().coverage).toMatchObject({ late: { count: 2 }, past: null });
    expect(dateOf(session.getState().coverage!.late!.from)).toBe('2024-01-09');
    expectNoLeak(session, s);
    expect(markerTimes(session)).toEqual([wall('2024-01-10')]);
  });

  it('fails as no bars in the window on a tape of lookback alone', async () => {
    const s: Scenario = {
      symbol: 'AAPL', interval: '1day', behindUtc: 5, bars: daily(dates('2023-03-01', '2024-01-05', weekday)),
      start: wall('2024-01-08'), end: wall('2024-01-12'),
      fills: [{ chart: wall('2024-01-09'), qty: 1 }],
      rows: [{ chart: wall('2024-01-08'), equity: 100, cash: 100 }],
    };
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const session = await replay(s, tape, false);
    warn.mockRestore();
    expect(session.getState()).toMatchObject({
      status: 'error', error: 'bars', readout: null, coverage: null,
      tapeError: { problem: 'empty', window: { from: '2024-01-08', to: '2024-01-12' } },
    });
    expect(session.getMarkers()).toEqual([]);
  });

  it('reads a crypto pair\'s weekend bars and shows its weekend fills on them', async () => {
    const bars: ChartBar[] = [];
    for (let t = wall('2024-01-07'); t <= wall('2024-01-16'); t += 30 * MIN) bars.push(bar(t, 40_000));
    const s: Scenario = {
      symbol: 'BTCUSD', interval: '1min', chartTz: 'UTC', behindUtc: 0, bars,
      start: wall('2024-01-12'), end: wall('2024-01-15', '23:30'),
      fills: [{ chart: wall('2024-01-13', '12:00'), qty: 1 }, { chart: wall('2024-01-14', '06:00'), qty: -1 }],
      rows: [
        { chart: wall('2024-01-12'), equity: 100_000, cash: 100_000 },
        { chart: wall('2024-01-13', '12:00'), equity: 100_000, cash: 60_000 },
        { chart: wall('2024-01-14', '06:00'), equity: 101_000, cash: 101_000 },
      ],
    };
    const session = await replay(s, tape);
    expect(session.getState()).toMatchObject({ status: 'ready', coverage: null });
    expectNoLeak(session, s);
    expect(markerTimes(session)).toEqual(s.fills.map((f) => f.chart));
  });

  it('carries a weekday ledger across the Spring Festival closure without a note, and notes a row that changed in it', async () => {
    const closed = (d: string) => d >= '2024-02-09' && d <= '2024-02-16';
    const days = dates('2023-03-01', '2024-03-01', (d) => weekday(d) && !closed(d));
    // A producer on a plain weekday calendar: rows through the closure, repeating the last session's.
    const rowDays = dates('2024-02-01', '2024-02-29', weekday);
    const equity = (d: string) => 1000 + days.filter((x) => x >= '2024-02-01' && x <= d).length;
    const s: Scenario = {
      symbol: '600519.SH', interval: '1day', behindUtc: -8, bars: daily(days),
      start: wall('2024-02-01'), end: wall('2024-02-29'),
      fills: [{ chart: wall('2024-02-19'), qty: 100 }],
      rows: rowDays.map((d) => ({ chart: wall(d), equity: equity(d), cash: d < '2024-02-19' ? 200_000 : 30_000 })),
    };
    const session = await replay(s, tape);
    expect(session.getState()).toMatchObject({ status: 'ready', coverage: null });
    expectNoLeak(session, s);

    // Interest paid on a closed day: shown on the first session after it.
    const paid: Scenario = { ...s, rows: s.rows.map((r) => (dateOf(r.chart) >= '2024-02-14' ? { ...r, equity: r.equity + 5 } : r)) };
    fetchStockData.mockClear();
    const again = await replay(paid, tape);
    expect(again.getState().coverage).toMatchObject({ late: { count: 1 }, past: null });
    expect(dateOf(again.getState().coverage!.late!.from)).toBe('2024-02-14');
    expectNoLeak(again, paid);
  });

  it('starts at the first session after a holiday the window opens on, and ends at the last before one it closes on', async () => {
    const holidays = new Set(['2024-01-15', '2024-02-19']);
    const days = dates('2023-03-01', '2024-02-23', (d) => weekday(d) && !holidays.has(d));
    const rowDays = dates('2024-01-15', '2024-02-19', weekday);
    const s: Scenario = {
      symbol: 'AAPL', interval: '1day', behindUtc: 5, bars: daily(days),
      start: wall('2024-01-15'), end: wall('2024-02-19'),
      fills: [{ chart: wall('2024-01-15'), qty: 10 }],
      rows: rowDays.map((d, i) => ({ chart: wall(d), equity: 1000 + i, cash: 0 })),
    };
    const session = await replay(s, tape);
    const state = session.getState();
    session.seek(state.lo);
    expect(dateOf(session.getState().time!)).toBe('2024-01-16');
    session.seek(state.hi);
    expect(dateOf(session.getState().time!)).toBe('2024-02-16');
    expect(state.coverage).toEqual({
      late: { count: 2, from: expect.any(Number), to: expect.any(Number) },
      past: { count: 1, after: wall('2024-02-16') },
      beyond: null,
    });
    expect(dateOf(state.coverage!.late!.from)).toBe('2024-01-15');
    expectNoLeak(session, s);
    expect(markerTimes(session)).toEqual([wall('2024-01-16')]);
  });
});
