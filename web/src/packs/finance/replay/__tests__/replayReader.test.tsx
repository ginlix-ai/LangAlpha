import React from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import type { IChartApi, ISeriesApi } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import type { ReplayFeed } from '../replayFeed';
import { createTestQueryClient } from '@/test/utils';
import { REPLAY_LOOKBACK_BARS } from '../replayModel';
import { useChartReplay } from '../useChartReplay';
import { ReplayReadout } from '../ReplayReadout';
import type { ReplayLabels } from '../ReplayBrackets';
import type { ReplaySession } from '../ReplaySession';
import type { ReplaySegment, ReplaySegmentsPrimitive } from '../ReplaySegmentsPrimitive';

/**
 * What a reader sees of a replayed account at a bar: the readout's words, the
 * open position's line, the closed trades' segments and the fill markers, off
 * the real session, readout and labels, over bars that are split-adjusted as
 * the chart's are.
 */

const DAY = 86400;
const HOUR = 3600;
/** Chart-clock seconds of a wall-clock date and time; a daily bar opens at its date's midnight. */
const wall = (date: string, hhmm = '00:00') => Date.parse(`${date}T${hhmm}:00Z`) / 1000;
/** New York's wall clock in January, as a feed stamps it. */
const ny = (date: string, hhmm: string) => wall(date, hhmm) + 5 * HOUR;

const bar = (time: number, close: number, low = close - 1, high = close + 1): ChartBar => ({ time, open: close, high, low, close, volume: 1 });
const LOOKBACK = REPLAY_LOOKBACK_BARS;
/** Bars behind the first of `shown`, `step` apart at `close`, so the chart's own bars cover the window. */
const withLookback = (shown: ChartBar[], step: number, close: number) =>
  [...Array.from({ length: LOOKBACK }, (_, i) => bar(shown[0].time - (LOOKBACK - i) * step, close)), ...shown];

const D0 = wall('2024-01-01');
/** A daily chart whose bar i closes at `closes[i]`, and a daily producer's stamp on it, the session's close. */
const dailyBars = (closes: number[]) => withLookback(closes.map((c, i) => bar(D0 + i * DAY, c)), DAY, closes[0]);
const at = (i: number) => D0 + i * DAY + 21 * HOUR;

type Rows = { qty: number; avgCost?: number | null; unrealized?: number | null; ret?: number | null; mark?: number | null; equity?: number; realized?: number | null }[];
/** An account in AAPL with a row at each of `times` and a fill per [time, qty]. */
function account(
  times: number[], rows: Rows, fills: [number, number][], over: Partial<ReplayFeed> = {},
): ReplayFeed {
  const column = <K extends 'avgCost' | 'unrealized' | 'ret' | 'mark'>(key: K) => rows.map((r) => r[key] ?? null);
  return {
    title: 'Run', interval: '1day', currency: 'USD', start: times[0], end: times.at(-1)!, symbols: ['AAPL'],
    fills: { time: fills.map(([t]) => t), symbol: fills.map(() => 0), qty: fills.map(([, q]) => q) },
    ledger: { time: times, equity: rows.map((r) => r.equity ?? 10000), realized: rows.map((r) => r.realized ?? null) },
    holdings: { AAPL: { qty: rows.map((r) => r.qty), avgCost: column('avgCost'), unrealized: column('unrealized'), ret: column('ret'), mark: column('mark') } },
    ...over,
  };
}
/** Round trips of AAPL as [open, close, side, entry, exit, ret]. */
const trades = (...list: [number, number | null, number, number | null, number | null, number | null][]): ReplayFeed['trades'] => ({
  symbol: list.map(() => 0), openTime: list.map((t) => t[0]), closeTime: list.map((t) => t[1]), side: list.map((t) => t[2]),
  entry: list.map((t) => t[3]), exit: list.map((t) => t[4]), ret: list.map((t) => t[5]),
});

const refs = { chart: { current: null as IChartApi | null }, series: { current: null as ISeriesApi<'Candlestick'> | null }, container: { current: null } };
const COLORS = { up: '#0a0', down: '#a00', neutral: '#888' };
const LABELS: ReplayLabels = { fill: () => 'fill', open: () => 'open', closed: () => 'closed' };

let session: ReplaySession;
let line: { price: number; title: string } | null = null;
let segments: readonly ReplaySegment[] = [];

/** A series that keeps the one price line and the segments put on it. */
const series = {
  createPriceLine: (options: { price: number; title: string }) => {
    line = { ...options };
    return { applyOptions: (next: object) => { Object.assign(line!, next); } };
  },
  removePriceLine: () => { line = null; },
  attachPrimitive: (p: ReplaySegmentsPrimitive) => { p.setSegments = (s) => { segments = s; }; },
  detachPrimitive: () => { segments = []; },
} as unknown as ISeriesApi<'Candlestick'>;

function Chart({ feed, bars, interval, code }: { feed: ReplayFeed; bars: ChartBar[]; interval: string; code: string }) {
  const [liveTape] = React.useState(() => ({ current: bars }));
  const [request] = React.useState(() => ({ account: 'run-12', feed, status: 'ready' as const, onExit: () => {} }));
  const replay = useChartReplay({
    request, symbol: 'AAPL', interval, theme: 'dark', chartRef: refs.chart, seriesRef: refs.series, containerRef: refs.container,
    liveTape, enabled: true, priceFormat: { code, places: 2 },
  });
  React.useLayoutEffect(() => replay.session.connect({ draw: () => {}, step: () => {}, sync: () => {}, restore: () => {} }), [replay.session]);
  React.useEffect(() => {
    session = replay.session;
    replay.session.liveLoaded('split_adjusted');
    replay.session.redraw();
  }, [replay.session]);
  return <>{replay.readout}</>;
}

/** Replays `feed` and reads the chart with the playhead on bar `i` of the ones given, lookback not counted. */
function replay(feed: ReplayFeed, bars: ChartBar[], interval = '1day', code = 'USD') {
  cleanup();
  line = null;
  segments = [];
  render(<QueryClientProvider client={createTestQueryClient()}><Chart feed={feed} bars={bars} interval={interval} code={code} /></QueryClientProvider>);
  expect(session.getState().status).toBe('ready');
  return (i: number) => {
    act(() => session.seek(LOOKBACK + i));
    expect(session.getState().idx).toBe(LOOKBACK + i);
    const readout = Object.fromEntries(screen.getAllByRole('term').map((dt) => [dt.textContent, dt.nextElementSibling!.textContent!.trim()]));
    return {
      readout,
      notes: screen.queryAllByRole('listitem').map((li) => li.textContent),
      line: line && { price: Number(line.price.toFixed(4)), label: line.title },
      segments: segments.map((s) => ({ from: Number(s.from.price.toFixed(4)), to: Number(s.to.price.toFixed(4)), label: s.label })),
      markers: session.getMarkers().map((m) => m.text),
    };
  };
}

const PRICES_OFF = "Some of the account's prices don't match this chart, so their lines are not drawn.";

beforeEach(() => {
  refs.series.current = series;
  vi.stubGlobal('requestAnimationFrame', () => 1);
});
afterEach(() => vi.unstubAllGlobals());

describe('a narrow chart', () => {
  // A buy a day: a wide chart labels the first and every tenth that has room.
  const days = Array.from({ length: 16 }, (_, i) => i);
  const daily = () => replay(account(
    days.map(at), days.map((i) => ({ qty: i + 1, avgCost: 100, unrealized: 0, mark: 100 })), days.map((i) => [at(i), 1]),
  ), dailyBars(days.map(() => 100)));
  const narrowed = (is: boolean) => act(() => session.setLook({ colors: COLORS, labels: LABELS, narrow: is }));
  const labelled = () => session.getMarkers().flatMap((m, i) => (m.text ? [i] : []));

  it('labels the newest fill alone, from the moment it narrows', () => {
    daily()(15);
    expect(labelled()).toEqual([0, 15]);
    narrowed(true);
    expect(labelled()).toEqual([15]);
    narrowed(false);
    expect(labelled()).toEqual([0, 15]);
  });

  it('dates the folded line where its figures are from before the bar', () => {
    // Rows on bars 0 and 4 only, with a fill on bar 1: at bar 1 the figures are bar 0's.
    replay(account([at(0), at(4)], [{ qty: 0 }, { qty: 1, avgCost: 100, mark: 100 }], [[at(1), 1]]), dailyBars([100, 100, 100, 100, 100]))(1);
    const { container } = render(<ReplayReadout session={session} narrow />);
    expect(within(container).getByRole('button', { name: /Account figures as of Jan 1, 2024/ })).toBeInTheDocument();
    act(() => session.seek(LOOKBACK + 4));
    expect(within(container).queryByText(/as of/)).toBeNull();
  });

  it('opens the notes of an account with no figures', () => {
    replay(account([], [], [], { start: at(0), end: at(4), notes: ['Its records are left out.'] }), dailyBars([100, 100, 100, 100, 100]));
    const card = within(render(<ReplayReadout session={session} narrow />).container);
    const toggle = card.getByRole('button', { name: 'Before the account\'s first record' });
    expect(card.queryByText(/left out/)).toBeNull();
    fireEvent.click(toggle);
    expect(card.getByText('Its records are left out.')).toBeInTheDocument();
  });

  it('folds the account to its equity and change, which opens the rest and closes it again', async () => {
    daily()(15);
    const { container } = render(<ReplayReadout session={session} narrow />);
    const card = within(container);
    const toggle = card.getByRole('button', { name: /^Equity/ });
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    expect(card.queryByRole('term')).toBeNull();
    fireEvent.click(toggle);
    expect(toggle).toHaveAttribute('aria-expanded', 'true');
    expect(card.getByText('Realized')).toBeInTheDocument();
    fireEvent.click(toggle);
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    await waitFor(() => expect(card.queryByRole('term')).toBeNull());
  });
});

describe('a share split the account declares', () => {
  it('leaves a sale on the split\'s own day the gain it was', () => {
    // 10 bought at 200, split 2:1 on bar 3, all 20 sold that day at 110.
    const see = replay(account(
      [0, 1, 2, 3, 4].map(at),
      [
        { qty: 0, mark: 198 }, { qty: 10, avgCost: 200, unrealized: 0, ret: 0, mark: 200 }, { qty: 10, avgCost: 200, unrealized: 100, ret: 0.05, mark: 210 },
        { qty: 0, unrealized: 0, mark: 110, realized: 200 }, { qty: 0, unrealized: 0, mark: 112, realized: 200 },
      ],
      [[at(1), 10], [at(3), -20]],
      { splits: { symbol: [0], time: [at(3)], ratio: [2] }, trades: trades([at(1), at(3), 1, 200, 110, 0.1]) },
    ), dailyBars([99, 100, 105, 110, 112]));

    expect(see(2)).toMatchObject({ line: { price: 100, label: 'Long 10 · +5.0% · 1 bar' }, readout: { AAPL: '10 @ $100.00', Unrealized: '+$100.00' }, segments: [] });
    expect(screen.getByText('10 @ $100.00')).toHaveAttribute('title', 'On the chart\'s price scale. The account\'s own figure: $200.00');
    expect(see(3)).toMatchObject({
      line: null, segments: [{ from: 100, to: 110, label: '+10.0% · 2 bars' }], readout: { AAPL: 'Flat', Realized: '+$200.00' },
      markers: ['Buy 10', 'Sell 20'], notes: [],
    });
  });

  it.each([
    ['a 25:1 split', 25, 'Long 250'],
    ['a 1:20 reverse split', 0.05, 'Long 5'],
  ])('draws the cost at one level through %s', (_, ratio, after) => {
    const qty = ratio > 1 ? 10 : 100;
    const own = (i: number, c: number) => (i < 3 ? c * ratio : c);
    const closes = [99, 100, 104, 105, 110];
    const see = replay(account(
      closes.map((_, i) => at(i)),
      closes.map((c, i) => ({
        qty: i < 1 ? 0 : i < 3 ? qty : i < 4 ? qty * ratio : 0, avgCost: i < 1 || i > 3 ? null : own(i, 100), ret: i < 1 || i > 3 ? null : c / 100 - 1, mark: own(i, c),
      })),
      [[at(1), qty], [at(4), -qty * ratio]],
      { splits: { symbol: [0], time: [at(3)], ratio: [ratio] }, trades: trades([at(1), at(4), 1, own(1, 100), 110, 0.1]) },
    ), dailyBars(closes));
    expect(see(2).line).toEqual({ price: 100, label: `Long ${qty} · +4.0% · 1 bar` });
    expect(see(3).line).toEqual({ price: 100, label: `${after} · +5.0% · 2 bars` });
    expect(see(4)).toMatchObject({ line: null, segments: [{ from: 100, to: 110, label: '+10.0% · 3 bars' }], notes: [] });
  });
});

describe('a split after the feed was saved', () => {
  it('hides the lines and says so, and keeps the markers and the figures', () => {
    // The feed is whole and says nothing of a 4:1 split since; the chart's bars are at a quarter.
    const see = replay(account(
      [0, 1, 2, 3].map(at),
      [
        { qty: 0, mark: 396 }, { qty: 10, avgCost: 400, unrealized: 0, ret: 0, mark: 400 }, { qty: 10, avgCost: 400, unrealized: 200, ret: 0.05, mark: 420, equity: 10200 },
        { qty: 0, unrealized: 0, mark: 440, equity: 10400, realized: 400 },
      ],
      [[at(1), 10], [at(3), -10]],
      { trades: trades([at(1), at(3), 1, 400, 440, 0.1]) },
    ), dailyBars([99, 100, 105, 110]));

    expect(see(2)).toMatchObject({
      line: null, notes: [PRICES_OFF], markers: ['Buy 10'],
      // The account's own cost, with no claim to be on the chart's prices.
      readout: { Equity: '$10,200 +2.0%', AAPL: '10 @ $400.00', Unrealized: '+$200.00' },
    });
    expect(screen.getByText('10 @ $400.00')).not.toHaveAttribute('title');
    expect(see(3)).toMatchObject({ line: null, segments: [], notes: [PRICES_OFF], markers: ['Buy 10', 'Sell 10'], readout: { Realized: '+$400.00' } });
  });
});

describe('a minute feed on a daily chart', () => {
  const [mon, tue, wed] = ['2024-01-08', '2024-01-09', '2024-01-10'];
  // Tuesday fell from 100 to 78.
  const daily = withLookback([bar(wall(mon), 100), bar(wall(tue), 78, 77, 101), bar(wall(wed), 80)], DAY, 100);
  const minutes = (over: Partial<ReplayFeed> = {}) => account(
    [ny(mon, '10:00'), ny(tue, '09:45'), ny(tue, '15:30')],
    [{ qty: 0, mark: 100 }, { qty: 10, avgCost: 100, unrealized: 0, ret: 0, mark: 100 }, { qty: 10, avgCost: 100, unrealized: -220, ret: -0.22, mark: 78 }],
    [[ny(tue, '09:45'), 10]],
    { interval: '1min', end: ny(wed, '16:00'), trades: trades([ny(tue, '09:45'), null, 1, 100, null, null]), ...over },
  );

  it('takes two marks a fifth apart inside one bar for the fall they are, not for a split', () => {
    const see = replay(minutes(), daily);
    expect(see(1)).toMatchObject({ line: { price: 100, label: 'Long 10 · -22.0% · 0 bars' }, readout: { AAPL: '10 @ $100.00', Unrealized: '-$220.00' }, notes: [] });
    expect(see(2)).toMatchObject({ line: { price: 100, label: 'Long 10 · -22.0% · 1 bar' }, notes: ['Account figures as of Jan 9, 2024, 15:30'] });
  });

  it('shows an evening fill and its row at the next day\'s bar', () => {
    const late = minutes();
    late.fills.time[0] = late.ledger.time[2] = late.trades!.openTime[0] = ny(tue, '18:00');
    late.holdings!.AAPL.qty[1] = 0;
    const see = replay(late, daily);
    expect(see(1)).toMatchObject({ line: null, markers: [], readout: { AAPL: 'Flat' } });
    expect(see(2)).toMatchObject({ line: { price: 100 }, markers: ['Buy 10'] });
    expect(see(2).notes[0]).toBe('Account figures as of Jan 9, 2024, 18:00');
  });
});

describe('a daily feed on an hour chart', () => {
  it('shows a day\'s fill, figures and close on the day\'s last bar', () => {
    const days = ['2024-01-08', '2024-01-09'];
    const OPENS = ['09:30', '10:30', '11:30', '12:30', '13:30', '14:30', '15:30'];
    // The chart runs on past the feed's end.
    const hours = withLookback([...days, '2024-01-10'].flatMap((d, k) => OPENS.map((o) => bar(wall(d, o), k ? 110 : 100))), HOUR, 100);
    const times = days.map((d) => wall(d));
    const see = replay(account(
      times, [{ qty: 10, avgCost: 100, unrealized: 0, ret: 0, mark: 100 }, { qty: 0, unrealized: 0, mark: 110, realized: 100 }], [[times[0], 10], [times[1], -10]],
      { trades: trades([times[0], times[1], 1, 100, 110, 0.1]) },
    ), hours, '1hour');
    // The window opens on the last bar of its first date.
    expect(session.getState().lo).toBe(LOOKBACK + 6);
    expect(see(6)).toMatchObject({ line: { price: 100, label: 'Long 10 · 0.0% · 0 bars' }, markers: ['Buy 10'], notes: [] });
    expect(see(12)).toMatchObject({ line: { price: 100, label: 'Long 10 · 0.0% · 6 bars' }, segments: [], markers: ['Buy 10'], notes: ['Account figures as of Jan 8, 2024'] });
    expect(see(13)).toMatchObject({ line: null, segments: [{ from: 100, to: 110, label: '+10.0% · 7 bars' }], markers: ['Buy 10', 'Sell 10'], readout: { AAPL: 'Flat', Realized: '+$100.00' } });
  });
});

describe('an account in one currency holding a listing in another', () => {
  it('reads prices in the listing\'s, before and after a split, and money in the account\'s', () => {
    const see = replay(account(
      [0, 1, 2].map(at), [{ qty: 0 }, { qty: 0.00001234, avgCost: 200, unrealized: 5, mark: 200 }, { qty: 0.00002468, avgCost: 100, unrealized: 6, mark: 100 }],
      [[at(1), 0.00001234]], { splits: { symbol: [0], time: [at(2)], ratio: [2] } },
    ), dailyBars([100, 100, 100]), '1day', 'HKD');
    expect(see(1)).toMatchObject({ readout: { AAPL: '0.00001234 @ HK$100.00', Unrealized: '+$5.00' }, markers: ['Buy 0.00001234'] });
    expect(screen.getByText('0.00001234 @ HK$100.00')).toHaveAttribute('title', 'On the chart\'s price scale. The account\'s own figure: HK$200.00');
  });
});

describe('what the account does not know', () => {
  it('reads as unknown, line by line, and draws nothing from it', () => {
    // Held from before its records at a cost it does not have, sold at bar 2 for a gain it cannot give.
    const see = replay(account(
      [0, 1, 2].map(at), [{ qty: 10, mark: 100 }, { qty: 10, mark: 105 }, { qty: 0, unrealized: 0, mark: 110 }], [[at(2), -10]],
      { trades: trades([at(0), at(2), 1, null, 110, null]) },
    ), dailyBars([100, 105, 110]));
    expect(see(1)).toMatchObject({ readout: { Cash: 'Unknown', AAPL: '10 @ Unknown', Unrealized: 'Unknown', Realized: 'Unknown' }, line: null, notes: [] });
    for (const el of [screen.getByText('10 @ Unknown'), ...screen.getAllByText('Unknown')]) expect(el).toHaveAttribute('title', 'The account\'s records do not give this figure.');
    expect(see(2)).toMatchObject({ readout: { AAPL: 'Flat', Unrealized: '$0.00', Realized: 'Unknown' }, segments: [], markers: ['Sell 10'], notes: [] });
  });

  it('labels a line and a segment with no return as such', () => {
    const see = replay(account(
      [0, 1, 2].map(at), [{ qty: 10, avgCost: 100 }, { qty: 10, avgCost: 100 }, { qty: 0 }], [[at(0), 10], [at(2), -10]],
      { trades: trades([at(0), at(2), 1, 100, 110, null]) },
    ), dailyBars([100, 105, 110]));
    expect(see(1).line).toEqual({ price: 100, label: 'Long 10 · return unknown · 1 bar' });
    // Flat, with nothing said of it, there is nothing open to be unknown.
    expect(see(2)).toMatchObject({ segments: [{ from: 100, to: 110, label: 'return unknown · 2 bars' }], readout: { AAPL: 'Flat', Unrealized: '—' } });
  });
});

describe('a position held from before the window', () => {
  it('shows the account\'s own figures from the first bar, and nothing worked out from the sale alone', () => {
    // Bought 20 bars before the window; the feed's only fill is the sale.
    const before = D0 - 20 * DAY + 21 * HOUR;
    const see = replay(account(
      [0, 1, 2].map(at),
      [{ qty: 10, avgCost: 80, unrealized: 200, ret: 0.25, mark: 100, realized: 500 }, { qty: 10, avgCost: 80, unrealized: 250, ret: 0.3125, mark: 105, realized: 500 }, { qty: 0, unrealized: 0, mark: 110, realized: 799 }],
      [[at(2), -10]],
      { trades: trades([before, at(2), 1, 80, 110, 0.374]) },
    ), dailyBars([100, 105, 110]));
    expect(see(0)).toMatchObject({ line: { price: 80, label: 'Long 10 · +25.0% · 20 bars' }, readout: { AAPL: '10 @ $80.00', Realized: '+$500.00' } });
    expect(see(2)).toMatchObject({ line: null, segments: [{ from: 80, to: 110, label: '+37.4% · 22 bars' }], readout: { Realized: '+$799.00' } });
  });

  it('gives no count of bars where it was opened before the chart\'s first one', () => {
    const see = replay(account(
      [0, 1].map(at), [{ qty: 10, avgCost: 80, ret: 0.25 }, { qty: 0 }], [[at(1), -10]],
      { trades: trades([D0 - 400 * DAY, at(1), 1, 80, 105, 0.3]) },
    ), dailyBars([100, 105]));
    expect(see(0).line).toEqual({ price: 80, label: 'Long 10 · +25.0%' });
    expect(see(1).segments).toEqual([{ from: 80, to: 105, label: '+30.0%' }]);
  });
});

describe('dividends and interest', () => {
  const INCOME = 'Div. & interest';
  const rows: Rows = [{ qty: 10, unrealized: 0 }, { qty: 10, unrealized: -20, equity: 10005 }, { qty: 10, unrealized: -20, equity: 9977 }, { qty: 10 }];
  const income = [0, 25, -3, null];
  const see = () => {
    const feed = account([at(0), at(1), at(2), at(3)], rows, [[at(0), 10]]);
    return { feed, bars: dailyBars([100, 98, 98, 98]) };
  };

  it('reads what the account got or paid beside its trades, and unknown where it does not say', () => {
    const { feed, bars } = see();
    const shown = replay({ ...feed, ledger: { ...feed.ledger, income } }, bars);
    expect([0, 1, 2, 3].map((i) => shown(i).readout[INCOME])).toEqual(['$0.00', '+$25.00', '-$3.00', 'Unknown']);
  });

  it('has no line for an account that had none', () => {
    const { feed, bars } = see();
    expect(replay(feed, bars)(1).readout).not.toHaveProperty(INCOME);
  });
});

describe('a ledger thinned past its fills', () => {
  it('shows each fill, and every figure as of the last row, with nothing brought forward', () => {
    // Rows at bars 0 and 4; bought at bar 1, sold at bar 2.
    const see = replay(account(
      [at(0), at(4)], [{ qty: 0, unrealized: 0, equity: 10000, realized: 0 }, { qty: 0, unrealized: 0, equity: 10098, realized: 98 }], [[at(1), 10], [at(2), -10]],
      { trades: trades([at(1), at(2), 1, 100, 110, 0.098]) },
    ), dailyBars([99, 100, 110, 111, 112]));
    expect(see(0).notes).toEqual([]);
    const row0 = { Equity: '$10,000 0.0%', AAPL: 'Flat', Unrealized: '$0.00', Realized: '$0.00' };
    expect(see(1)).toMatchObject({ readout: row0, notes: ['Account figures as of Jan 1, 2024'], line: null, markers: ['Buy 10'] });
    expect(see(3)).toMatchObject({ readout: row0, notes: ['Account figures as of Jan 1, 2024'], segments: [{ label: '+9.8% · 1 bar' }], markers: ['Buy 10', 'Sell 10'] });
    expect(see(4)).toMatchObject({ readout: { Equity: '$10,098 +1.0%', Realized: '+$98.00' }, notes: [] });
  });

  it('drops the line of a trade shown as closed, though the last row still holds it', () => {
    const see = replay(account(
      [at(0), at(1), at(4)], [{ qty: 0 }, { qty: 10, avgCost: 100, ret: 0 }, { qty: 0 }], [[at(1), 10], [at(3), -10]],
      { trades: trades([at(1), at(3), 1, 100, 111, 0.11]) },
    ), dailyBars([99, 100, 110, 111, 112]));
    expect(see(2)).toMatchObject({ line: { price: 100, label: 'Long 10 · 0.0% · 1 bar' }, segments: [] });
    expect(see(3)).toMatchObject({ line: null, segments: [{ label: '+11.0% · 2 bars' }], readout: { AAPL: '10 @ $100.00' }, notes: ['Account figures as of Jan 2, 2024'] });
  });
});

describe('a trade that closes later', () => {
  it('reads exactly as one that never closes, at every bar before its close', () => {
    const closes = [99, 100, 105, 110, 112];
    const rows: Rows = closes.map((c, i) => (i >= 1 && i < 4 ? { qty: 10, avgCost: 100, unrealized: 0, ret: c / 100 - 1, mark: c } : { qty: 0, unrealized: 0, mark: c }));
    /** What is on the chart at bars 0 to 3, bar 4's mark off by `off`. */
    const before = (close: number | null, exit: number | null, ret: number | null, off = 1) => {
      const see = replay(account(
        closes.map((_, i) => at(i)), rows.map((r, i) => (i === 4 ? { ...r, mark: r.mark! * off } : r)), [[at(1), 10], [at(4), -10]],
        { trades: trades([at(1), close, 1, 100, exit, ret]) },
      ), dailyBars(closes));
      return [0, 1, 2, 3].map(see);
    };
    const never = before(null, null, null);
    expect(never[2]).toMatchObject({ line: { price: 100, label: 'Long 10 · +5.0% · 1 bar' }, segments: [], notes: [] });
    expect(before(at(4), 112, 0.12)).toEqual(never);
    // Nor does it say yet that the close will be on prices that do not fit.
    expect(before(at(4), 112, 0.12, 4)).toEqual(never);
  });
});
