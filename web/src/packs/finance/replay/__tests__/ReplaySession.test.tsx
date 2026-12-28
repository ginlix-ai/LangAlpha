import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { PriceScaleMode, type IChartApi, type LogicalRange } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import type { ReplayFeed } from '../replayFeed';
import { ReplaySession, restoreAxes, type ReplayHost, type ReplayRequest, type ReplayState } from '../ReplaySession';
import { ReplayReadout } from '../ReplayReadout';
import { ReplayTransport } from '../ReplayTransport';
import { ReplayTapeError, type ReplayTape, type ReplayTapeLoader } from '../replayTape';

const DAY = 86400;
const D0 = Date.UTC(2023, 0, 2) / 1000;
const bars = (count: number, base = 100, from = 0): ChartBar[] => Array.from({ length: count }, (_, k) => {
  const i = from + k;
  const close = base + i;
  return { time: D0 + i * DAY, open: close, high: close + 1, low: close - 1, close, volume: 1000 };
});
const BARS = bars(250);
const MSFT = bars(250, 300);
const at = (bar: number) => D0 + bar * DAY + 21 * 3600;

const FEED: ReplayFeed = {
  title: 'Run #12',
  interval: '1day',
  currency: 'USD',
  start: at(210),
  end: at(240),
  symbols: ['AAPL', 'MSFT'],
  fills: { time: [at(215), at(225)], symbol: [0, 0], qty: [10, -10] },
  ledger: { time: [at(210), at(220), at(230)], equity: [10000, 10050, 10100], cash: [10000, 7350, 10100], realized: [0, 0, 100] },
  holdings: { AAPL: { qty: [0, 10, 0], avgCost: [null, 265, null], unrealized: [0, 50, 0], ret: [null, 0.0189, null] } },
};
const FEED_B: ReplayFeed = { ...FEED, title: 'Run #13', holdings: undefined, ledger: { time: [at(210), at(220)], equity: [20000, 20500] } };

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function hostSpy() {
  return {
    draw: vi.fn<ReplayHost['draw']>(),
    step: vi.fn<ReplayHost['step']>(),
    sync: vi.fn<ReplayHost['sync']>(),
    restore: vi.fn<ReplayHost['restore']>(),
  };
}

/** A pane whose price axis is fitted, or fixed at `range`. */
function fakePane(range: { from: number; to: number } | null = null, mode = PriceScaleMode.Normal) {
  const axis = { autoScale: !range, mode, range };
  const scale = {
    options: () => ({ autoScale: axis.autoScale, mode: axis.mode }),
    applyOptions: (next: Partial<typeof axis>) => { Object.assign(axis, next); },
    getVisibleRange: () => axis.range,
    setVisibleRange: (next: { from: number; to: number }) => { axis.autoScale = false; axis.range = next; },
  };
  return { priceScale: () => scale };
}

/**
 * A chart's time scale; with `bars`, it holds a view only as far as putting the
 * last bar at its left edge, as the real one does. `atPaint` is the real one's
 * timing: new data keeps the view's distance from the last bar at once, and a
 * view asked for is applied at the next frame, the old one read back until then.
 */
function fakeChart(initial: { from: number; to: number }, bars?: () => number, { atPaint = false, panes = [] as ReturnType<typeof fakePane>[] } = {}) {
  let view = initial;
  const apply = (range: typeof view) => {
    const last = bars ? bars() - 1 : Infinity;
    const shift = Math.max(0, range.from - last);
    view = { from: range.from - shift, to: range.to - shift };
  };
  const scale = {
    options: () => ({ shiftVisibleRangeOnNewBar: true }),
    applyOptions: vi.fn(),
    getVisibleLogicalRange: () => view,
    setVisibleLogicalRange: (range: typeof view) => {
      if (atPaint) requestAnimationFrame(() => apply(range));
      else apply(range);
    },
  };
  const chart = { timeScale: () => scale, panes: () => panes } as unknown as IChartApi;
  /** New data with `before` bars replaced by `after`. */
  const setData = (before: number, after: number) => {
    if (atPaint) view = { from: view.from + after - before, to: view.to + after - before };
  };
  return Object.assign(chart, { setData });
}

/** A session on a chart whose first load has come back (`settled`, the default) with `live`. */
function setup({ live = BARS, loadTape, chart = null, settled = true }: {
  live?: ChartBar[]; loadTape?: ReplayTapeLoader; chart?: IChartApi | null; settled?: boolean;
} = {}) {
  const liveTape = { current: live };
  const host = hostSpy();
  const session = new ReplaySession({ chart: { current: chart }, series: { current: null }, liveTape, loadTape });
  session.connect(host);
  session.setContext({ symbol: 'AAPL', interval: '1day' });
  if (settled) session.liveLoaded(undefined);
  const states: ReplayState[] = [];
  session.subscribe(() => states.push(session.getState()));
  return { host, session, liveTape, states };
}

const request = (feed: ReplayFeed, onExit = () => {}): ReplayRequest => ({ account: 'run-12', feed, status: 'ready', onExit });
/** The first bar of the last full draw, by identity: which tape it came from. */
const drawnFrom = (host: ReturnType<typeof hostSpy>) => host.draw.mock.lastCall?.[0][0];

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

describe('a feed replay\'s own tape and the chart\'s', () => {
  // The chart's bars start at bar 100, short of the lookback the window needs.
  const SHORT = BARS.slice(100);
  const OWN = BARS.map((b) => ({ ...b }));

  it('shows nothing of the last symbol\'s bars when the feed changes with the symbol', () => {
    const { session, liveTape, states } = setup();
    act(() => session.setRequest(request(FEED)));
    expect(session.getState().status).toBe('ready');
    states.length = 0;
    // As the chart's effects run: the switch and the new feed, then the load that drops the old bars.
    act(() => {
      session.setContext({ symbol: 'MSFT', interval: '1day' });
      session.setRequest(request({ ...FEED, title: 'Another run' }));
    });
    expect(states.length).toBeGreaterThan(0);
    expect(states.every((s) => s.quote === null && s.status === 'loading')).toBe(true);
    liveTape.current = BARS.map((b) => ({ ...b, close: 7 }));
    act(() => { session.liveCleared(); session.liveLoaded(undefined); session.redraw(); });
    expect(session.getState()).toMatchObject({ status: 'ready', quote: { bar: { close: 7 } } });
  });

  it('drops its own tape when the chart\'s bars cover the window first, and the reply that comes later', async () => {
    const reply = deferred<ReplayTape>();
    const loadTape = vi.fn<ReplayTapeLoader>(() => reply.promise);
    const { host, session, liveTape } = setup({ live: SHORT, loadTape });
    act(() => session.setRequest(request(FEED)));
    expect(session.getState()).toMatchObject({ status: 'loading', idx: -1 });
    expect(loadTape).toHaveBeenCalledTimes(1);
    const { signal } = loadTape.mock.calls[0][0];

    liveTape.current = BARS;
    act(() => { session.redraw(); });
    expect(signal?.aborted).toBe(true);
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 210 });
    expect(drawnFrom(host)).toBe(BARS[0]);

    host.draw.mockClear();
    await act(async () => reply.resolve({ bars: OWN }));
    expect(host.draw).not.toHaveBeenCalled();
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 210 });
  });

  it('plays its own tape when it comes back first, and the chart\'s once they cover the window', async () => {
    const reply = deferred<ReplayTape>();
    const { host, session, liveTape } = setup({ live: SHORT, loadTape: () => reply.promise });
    act(() => session.setRequest(request(FEED)));
    await act(async () => reply.resolve({ bars: OWN }));
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 210 });
    expect(drawnFrom(host)).toBe(OWN[0]);

    act(() => session.seek(220));
    liveTape.current = BARS;
    act(() => { session.redraw(); });
    expect(drawnFrom(host)).toBe(BARS[0]);
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 220 });
  });

  it('plays on its own tape again while the chart loads its bars again', async () => {
    const { host, session, liveTape } = setup({ live: SHORT, loadTape: () => Promise.resolve({ bars: OWN }) });
    await act(async () => session.setRequest(request(FEED)));
    act(() => session.seek(220));
    liveTape.current = BARS;
    act(() => { session.redraw(); });
    expect(drawnFrom(host)).toBe(BARS[0]);
    liveTape.current = [];
    act(() => session.liveCleared());
    expect(drawnFrom(host)).toBe(OWN[0]);
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 220 });
  });

  it('leaves the chart its own bars when a reader ends the replay on hearing they failed', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const reply = deferred<ReplayTape>();
    const { host, session } = setup({ live: SHORT, loadTape: () => reply.promise });
    act(() => session.setRequest(request(FEED)));
    const order: string[] = [];
    host.draw.mockImplementation(() => { order.push('draw'); });
    host.restore.mockImplementation(() => { order.push('restore'); });
    session.subscribe(() => { if (session.getState().status === 'error') session.setRequest(null); });
    await act(async () => reply.reject(new Error('upstream down')));
    expect(order.at(-1)).toBe('restore');
    expect(session.getState().active).toBe(false);
    warn.mockRestore();
  });

  it('keeps playing when a request it no longer needs fails', async () => {
    const reply = deferred<ReplayTape>();
    // A loader that ignores the abort, so only the request's generation can drop its reply.
    const { session, liveTape } = setup({ live: SHORT, loadTape: () => reply.promise });
    act(() => session.setRequest(request(FEED)));
    liveTape.current = BARS;
    act(() => { session.redraw(); });
    act(() => session.play());
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    await act(async () => reply.reject(new Error('upstream down')));
    expect(warn).not.toHaveBeenCalled();
    expect(session.getState()).toMatchObject({ playing: true, status: 'ready', error: null });
    warn.mockRestore();
  });
});

describe('moving the chart under a replay', () => {
  function playingFeed(loadTape?: ReplayTapeLoader) {
    const ctx = setup({ loadTape });
    act(() => ctx.session.setRequest(request(FEED)));
    act(() => ctx.session.seek(220));
    act(() => ctx.session.play());
    expect(ctx.session.getState()).toMatchObject({ playing: true, readout: expect.objectContaining({ equity: 10050 }) });
    ctx.states.length = 0;
    return ctx;
  }

  it('pauses and goes blank in one step on a symbol switch, then picks up at the same time on the new bars', () => {
    const pending = deferred<ReplayTape>();
    const { session, liveTape, states } = playingFeed(() => pending.promise);
    render(<ReplayReadout session={session} />);
    const time = session.getState().time;

    // The chart empties for the new symbol, and its bars are on the way.
    liveTape.current = [];
    act(() => session.setContext({ symbol: 'MSFT', interval: '1day' }));
    act(() => { session.redraw(); });
    expect(session.getState()).toMatchObject({
      symbol: 'MSFT', status: 'loading', playing: false, idx: -1, time: null, quote: null, readout: null, timeline: null,
    });
    // No reader ever saw the new symbol beside the old one's figures.
    expect(states.filter((s) => s.symbol === 'MSFT' && (s.quote || s.readout || s.playing))).toEqual([]);
    expect(screen.getByText('Loading the replay…')).toBeInTheDocument();
    expect(screen.queryByText('$10,050')).toBeNull();

    liveTape.current = MSFT;
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    expect(session.getState()).toMatchObject({ status: 'ready', time, playing: false });
    expect(session.getState().quote?.bar).toBe(MSFT[220]);
  });

  it('stays at the same instant on a symbol of another venue\'s clock', () => {
    // Hour bars around the clock, each chart on its own venue's wall clock.
    const HOURS: ChartBar[] = BARS.map((b, i) => ({ ...b, time: D0 + i * 3600 }));
    const { session, liveTape } = setup({ live: HOURS });
    act(() => session.setContext({ symbol: 'AAPL', interval: '1hour' }));
    act(() => { session.liveLoaded(undefined); session.redraw(); session.startPlain(); session.seek(100); });
    expect(session.getState().time).toBe(D0 + 100 * 3600);
    act(() => session.setContext({ symbol: '0700.HK', interval: '1hour' }));
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    expect(session.getState().time).toBe(D0 + 113 * 3600);
    liveTape.current = BARS;
    act(() => session.setContext({ symbol: '0700.HK', interval: '1day' }));
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    expect(session.getState().time).toBe(BARS[4].time);
  });

  it('says the bars failed after a switch, and shows none of the old figures', async () => {
    const failed = deferred<ReplayTape>();
    const { session, liveTape } = playingFeed(() => failed.promise);
    render(<ReplayReadout session={session} />);
    liveTape.current = [];
    act(() => session.setContext({ symbol: 'MSFT', interval: '1day' }));
    // The chart's own load for the new symbol came back with nothing.
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    await act(async () => failed.reject(new Error('no bars')));
    warn.mockRestore();
    expect(session.getState()).toMatchObject({ status: 'error', error: 'bars', quote: null, readout: null, playing: false });
    expect(screen.getByText('Prices for this replay could not be loaded.')).toBeInTheDocument();
    expect(screen.queryByText('$10,050')).toBeNull();
  });

  it('pauses and goes blank on an interval change', () => {
    const { session, liveTape, states } = playingFeed(() => new Promise(() => {}));
    liveTape.current = [];
    act(() => session.setContext({ symbol: 'AAPL', interval: '1hour' }));
    expect(session.getState()).toMatchObject({ interval: '1hour', playing: false, quote: null, readout: null, timeline: null, time: null });
    expect(states.filter((s) => s.interval === '1hour' && (s.quote || s.readout))).toEqual([]);
  });

  it('pauses on a feed replaced while playing, and never reads the new feed against the old one\'s figures', () => {
    const { session, states } = playingFeed();
    act(() => session.setRequest(request(FEED_B)));
    expect(session.getState()).toMatchObject({ playing: false, feed: FEED_B, status: 'ready' });
    expect(session.getState().readout?.equity).toBeGreaterThanOrEqual(20000);
    expect(states.filter((s) => s.feed === FEED_B && s.readout && s.readout.equity < 20000)).toEqual([]);
  });
});

describe('leaving a replay', () => {
  it('gives back the view it left, by time, after older history came in during playback', () => {
    const chart = fakeChart({ from: 100, to: 180 });
    const { host, session, liveTape } = setup({ chart });
    act(() => session.startPlain());
    act(() => session.play());
    act(() => { vi.advanceTimersByTime(400); });

    // Fifty older bars page in ahead of the ones the replay started on.
    const older = bars(50, 100, -50);
    liveTape.current = [...older, ...BARS];
    act(() => { session.redraw(); });
    act(() => session.exit());

    const view = host.restore.mock.lastCall![0] as LogicalRange;
    expect(liveTape.current[view.from].time).toBe(BARS[100].time);
    expect(view.to - view.from).toBe(80);
  });

  it('opens on the default view where the bars it left from are gone', () => {
    const chart = fakeChart({ from: 100, to: 180 });
    const { host, session, liveTape } = setup({ chart });
    act(() => session.startPlain());
    liveTape.current = bars(250, 100, 500);
    act(() => session.exit());
    expect(host.restore).toHaveBeenLastCalledWith(null, []);
  });

  it('leaves the price axes the reader had fixed, and fits the ones they had not', () => {
    const [prices, rsi, layer] = [fakePane(), fakePane(), fakePane({ from: 40, to: 60 })];
    const panes = [prices, rsi, layer];
    const { host, session } = setup({ chart: fakeChart({ from: 100, to: 180 }, undefined, { panes }) });
    act(() => session.startPlain());
    // Dragged during the replay: that goes with it.
    prices.priceScale().setVisibleRange({ from: 1, to: 2 });
    // RSI hidden during the replay: the pane below it moves up, and is still the fixed one.
    panes.splice(1, 1);
    act(() => session.exit());
    expect(host.restore.mock.lastCall![1]).toHaveLength(1);
    expect(host.restore.mock.lastCall![1][0].pane).toBe(layer);
  });

  it.each([['a plain', PriceScaleMode.Normal], ['a percent', PriceScaleMode.Percentage]])(
    'gives %s axis the range the reader had fixed, after a Fit all during the replay', (_, mode) => {
      const pane = fakePane({ from: 100, to: 1000 }, mode);
      const chart = fakeChart({ from: 100, to: 180 }, undefined, { panes: [pane] });
      const { host, session } = setup({ chart });
      act(() => session.startPlain());
      pane.priceScale().applyOptions({ autoScale: true, range: { from: 0, to: 1 } });
      act(() => session.exit());
      restoreAxes(chart, host.restore.mock.lastCall![1]);
      expect(pane.priceScale().options()).toEqual({ autoScale: false, mode });
      expect(pane.priceScale().getVisibleRange()).toEqual({ from: 100, to: 1000 });
    });

  it.each([['since put in other units', PriceScaleMode.Normal, PriceScaleMode.Percentage], ['has in logs, which takes no range', PriceScaleMode.Logarithmic, PriceScaleMode.Logarithmic]])('leaves an axis the reader %s', (_, was, mode) => {
    const pane = fakePane({ from: 100, to: 1000 }, was);
    const chart = fakeChart({ from: 100, to: 180 }, undefined, { panes: [pane] });
    const { host, session } = setup({ chart });
    act(() => session.startPlain());
    pane.priceScale().applyOptions({ mode, range: { from: -5, to: 5 } });
    act(() => session.exit());
    restoreAxes(chart, host.restore.mock.lastCall![1]);
    expect(pane.priceScale().getVisibleRange()).toEqual({ from: -5, to: 5 });
  });

  it('passes over a fixed axis whose pane is gone, and still gives the others back', () => {
    const [prices, rsi, layer] = [fakePane(), fakePane({ from: 20, to: 80 }), fakePane({ from: 40, to: 60 })];
    const panes = [prices, rsi, layer];
    const chart = fakeChart({ from: 100, to: 180 }, undefined, { panes });
    const { host, session } = setup({ chart });
    act(() => session.startPlain());
    // RSI hidden, whose scale the library no longer answers for; then a Fit all.
    panes.splice(1, 1);
    rsi.priceScale = () => { throw new Error('Value is null'); };
    layer.priceScale().applyOptions({ autoScale: true, range: { from: 0, to: 1 } });
    act(() => session.exit());
    restoreAxes(chart, host.restore.mock.lastCall![1]);
    expect(layer.priceScale().getVisibleRange()).toEqual({ from: 40, to: 60 });
  });

  it('fits every price axis where the chart is on another symbol by then', () => {
    const { host, session } = setup({ chart: fakeChart({ from: 100, to: 180 }, undefined, { panes: [fakePane({ from: 1, to: 2 })] }) });
    act(() => session.startPlain());
    act(() => session.setContext({ symbol: 'MSFT', interval: '1day' }));
    act(() => session.exit());
    expect(host.restore).toHaveBeenLastCalledWith(null, []);
  });
});

describe('playback', () => {
  it('stops when the chart reads its bars again, and waits at its time for the new ones', () => {
    const { session, liveTape } = setup();
    act(() => session.startPlain());
    act(() => session.play());
    const { time } = session.getState();
    liveTape.current = [];
    act(() => { session.redraw(); });
    expect(session.getState()).toMatchObject({ playing: false, idx: -1, quote: null });
    // More history than before, so the bar is at another index.
    liveTape.current = bars(300, 100, -100);
    act(() => { session.redraw(); });
    expect(session.getState()).toMatchObject({ playing: false, time });
    expect(session.getState().quote?.bar.time).toBe(time);
  });

  it('draws the chart afresh as it takes the last greyed bar, so its last price shows again', () => {
    const { host, session } = setup();
    act(() => session.startPlain());
    act(() => session.setShowFuture(true));
    act(() => session.stepBy(BARS.length - 2 - session.getState().idx));
    host.draw.mockClear();
    act(() => session.stepBy(1));
    expect(host.draw).toHaveBeenCalledTimes(1);
    expect(host.draw.mock.lastCall![0]).toHaveLength(BARS.length);
    expect(host.draw.mock.lastCall![1] ?? []).toHaveLength(0);
  });

  it('carries on where it was after the tab was away, rather than jumping by the time it was gone', () => {
    let frame: FrameRequestCallback | null = null;
    vi.spyOn(globalThis, 'requestAnimationFrame').mockImplementation((cb) => { frame = cb; return 1; });
    const { session } = setup();
    act(() => session.startPlain());
    const from = session.getState().idx;
    act(() => session.play());
    // A minute with no frames, as a background tab gets.
    act(() => frame!(performance.now() + 60_000));
    expect(session.getState().idx - from).toBeLessThanOrEqual(3);
    expect(session.getState().playing).toBe(true);
  });

  it('follows a jump back: the playhead lands near the right edge, not on the left one', () => {
    let shown = 0;
    const chart = fakeChart({ from: 100, to: 199 }, () => shown);
    const { session, host } = setup({ chart });
    host.draw.mockImplementation((bars) => { shown = bars.length; });
    act(() => session.startPlain());
    act(() => session.seek(245));
    // Back past the view's left edge: redrawn to bar 60, the old view is held with bar 60 at its left edge.
    act(() => session.seek(60));
    const view = chart.timeScale().getVisibleLogicalRange()!;
    expect(view.to - 60).toBeCloseTo((view.to - view.from) * 0.12);
  });

  it('follows a jump back on a chart that moves its view only when it paints', () => {
    let shown = 0;
    const chart = fakeChart({ from: 100, to: 199 }, () => shown, { atPaint: true });
    const { session, host } = setup({ chart });
    shown = 200;
    host.draw.mockImplementation((bars) => { chart.setData(shown, bars.length); shown = bars.length; });
    act(() => session.startPlain());
    act(() => { vi.advanceTimersToNextFrame(); });
    act(() => session.seek(60));
    act(() => { vi.advanceTimersToNextFrame(); });
    const view = chart.timeScale().getVisibleLogicalRange()!;
    expect(view.to - 60).toBeCloseTo((view.to - view.from) * 0.12);
  });

  it('builds the fill markers once per feed and shows a prefix of them', () => {
    const { session } = setup();
    act(() => session.setRequest(request(FEED)));
    act(() => session.seek(220));
    const first = session.getMarkers();
    expect(first).toHaveLength(1);
    act(() => session.seek(221));
    expect(session.getMarkers()).toBe(first);
    act(() => session.seek(226));
    expect(session.getMarkers()).toHaveLength(2);
    expect(session.getMarkers()[0]).toBe(first[0]);
  });
});

describe('the feed\'s own clock', () => {
  it('lays an intraday feed\'s fill on its own session\'s bar of a daily chart, and an evening one at the next', () => {
    // 15:00 in New York on bar 215's date is 19:00 UTC, in the session; 22:00 is 02:00 UTC the next day, after its close.
    const afternoon = D0 + 215 * DAY + 19 * 3600;
    const evening = D0 + 216 * DAY + 2 * 3600;
    const feed: ReplayFeed = {
      ...FEED, interval: '5min', fills: { time: [afternoon, evening], symbol: [0, 0], qty: [10, -10] },
      // Rows at 15:00 in New York, in their sessions.
      ledger: { ...FEED.ledger, time: FEED.ledger.time.map((t) => t - 2 * 3600) },
    };
    const { session } = setup();
    act(() => session.setRequest(request(feed)));
    act(() => session.seek(220));
    expect(session.getMarkers().map((m) => m.time)).toEqual([BARS[215].time, BARS[216].time]);
    // The evening fill is after the bar of its date ends, at the session's close.
    expect(session.getState().coverage).toMatchObject({ late: { count: 1, from: evening - 4 * 3600 } });
  });
});

describe('history missing from the bars', () => {
  // A week without bars around the first fill (bar 215) and the ledger row at bar 220.
  const HOLEY = [...BARS.slice(0, 213), ...BARS.slice(221)];

  it('plays the chart\'s own bars over a hole, showing what fell in it at the next bar, and says so in the footnote', () => {
    const loadTape = vi.fn<ReplayTapeLoader>();
    const { session } = setup({ live: HOLEY, loadTape });
    act(() => session.setRequest(request(FEED)));
    expect(loadTape).not.toHaveBeenCalled();
    expect(session.getState()).toMatchObject({ status: 'ready', coverage: { late: { count: 2 }, past: null } });
    render(<ReplayReadout session={session} />);
    act(() => session.seek(212));
    expect(session.getMarkers()).toHaveLength(0);
    expect(session.getState().readout).toMatchObject({ equity: 10000 });
    // The figures are the row of bar 210's, and say so.
    expect(screen.getByText('Account figures as of Jul 31, 2023')).toBeInTheDocument();
    act(() => session.seek(213));
    expect(session.getMarkers().map((m) => m.time)).toEqual([BARS[221].time]);
    expect(session.getState().readout).toMatchObject({ equity: 10050, position: { qty: 10 } });
    expect(screen.getByText(/^The account has 2 records between \w{3} \d+, 2023 and \w{3} \d+, 2023 where the chart has no bar; each shows at the next bar\.$/)).toBeInTheDocument();
  });

  it('fails as no prices over the replay\'s dates when its own tape holds only the lookback before them', async () => {
    const reply = deferred<ReplayTape>();
    const { session } = setup({ live: BARS.slice(100), loadTape: () => reply.promise });
    act(() => session.setRequest(request(FEED)));
    render(<ReplayReadout session={session} />);
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    await act(async () => reply.resolve({ bars: BARS.slice(0, 205) }));
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
    expect(session.getState()).toMatchObject({
      status: 'error', error: 'bars', quote: null, readout: null, coverage: null,
      tapeError: { problem: 'empty', window: { from: '2023-07-31', to: '2023-08-30' } },
    });
    expect(screen.getByText('There are no prices for this symbol over the replay\'s dates. (2023-07-31 to 2023-08-30)')).toBeInTheDocument();
  });

  it('says what was wrong with the bars it read, and does not ask again until the chart reads its own again', async () => {
    const reply = deferred<ReplayTape>();
    const loadTape = vi.fn<ReplayTapeLoader>(() => reply.promise);
    const { session } = setup({ live: BARS.slice(100), loadTape });
    act(() => session.setRequest(request(FEED)));
    render(<ReplayTransport session={session} colors={{ track: '#111', playhead: '#fff', up: '#0f0', down: '#f00', drawdown: '#f00', band: '#00f', bandMuted: '#888' }} />);
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    await act(async () => reply.reject(new ReplayTapeError('truncated', 'cut short', { from: '2023-05-01', to: '2023-06-30' })));
    warn.mockRestore();
    expect(screen.getByText('The price provider sent only part of the history this replay needs. (2023-05-01 to 2023-06-30)')).toBeInTheDocument();
    // A moving average or a theme change draws the chart again.
    act(() => { session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(1);
    expect(session.getState()).toMatchObject({ status: 'error', error: 'bars' });
    act(() => session.liveCleared());
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(2);
  });
});

describe('a feed that failed', () => {
  it('shows the feed\'s own words for why, else a line of its own', () => {
    const { session } = setup();
    render(<ReplayReadout session={session} />);
    const colors = { track: '#111', playhead: '#fff', up: '#0f0', down: '#f00', drawdown: '#f00', band: '#00f', bandMuted: '#888' };
    const { unmount } = render(<ReplayTransport session={session} colors={colors} />);
    act(() => session.setRequest({ account: 'run-12', feed: null, status: 'error', error: 'Run 12 was deleted.', onExit: () => {} }));
    expect(screen.getByText('Run 12 was deleted.')).toBeInTheDocument();
    act(() => session.setRequest({ account: 'run-12', feed: null, status: 'error', error: null, onExit: () => {} }));
    expect(screen.getByText('This replay could not be loaded.')).toBeInTheDocument();
    unmount();
  });
});

describe('the price basis of a feed replay\'s own tape', () => {
  // The chart's bars start at bar 100, short of the lookback the window needs.
  const SHORT = BARS.slice(100);

  it('waits for the chart\'s first load when the feed comes first, then asks on the chart\'s basis', async () => {
    const reply = deferred<ReplayTape>();
    const loadTape = vi.fn<ReplayTapeLoader>(() => reply.promise);
    const { session, liveTape } = setup({ live: [], loadTape, settled: false });
    act(() => session.setRequest(request(FEED)));
    expect(loadTape).not.toHaveBeenCalled();
    expect(session.getState()).toMatchObject({ status: 'loading', error: null });

    // The chart's bars land, on split-adjusted prices, without covering the window.
    liveTape.current = SHORT;
    act(() => { session.liveLoaded('split_adjusted'); session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(1);
    expect(loadTape.mock.calls[0][0]).toMatchObject({ priceTreatment: 'split_adjusted' });
    await act(async () => reply.resolve({ bars: BARS.map((b) => ({ ...b })) }));
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 210 });
  });

  it('asks on the chart\'s basis when the chart\'s load came first', () => {
    const loadTape = vi.fn<ReplayTapeLoader>(() => new Promise(() => {}));
    const { session } = setup({ live: SHORT, loadTape, settled: false });
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    act(() => session.setRequest(request(FEED)));
    expect(loadTape).toHaveBeenCalledTimes(1);
    expect(loadTape.mock.calls[0][0]).toMatchObject({ priceTreatment: 'raw' });
  });

  it('asks for nothing when the chart\'s first load covers the window', () => {
    const loadTape = vi.fn<ReplayTapeLoader>(() => new Promise(() => {}));
    const { host, session, liveTape } = setup({ live: [], loadTape, settled: false });
    act(() => session.setRequest(request(FEED)));
    liveTape.current = BARS;
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    expect(loadTape).not.toHaveBeenCalled();
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 210 });
    expect(drawnFrom(host)).toBe(BARS[0]);
  });

  it('reads its tape again, never the old one, once the chart\'s bars come on another basis', async () => {
    const replies = [deferred<ReplayTape>(), deferred<ReplayTape>()];
    let asked = 0;
    const loadTape = vi.fn<ReplayTapeLoader>(() => replies[asked++].promise);
    const { host, session, liveTape } = setup({ live: SHORT, loadTape, settled: false });
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    act(() => session.setRequest(request(FEED)));
    const raw = BARS.map((b) => ({ ...b }));
    await act(async () => replies[0].resolve({ bars: raw, priceTreatment: 'raw' }));
    expect(drawnFrom(host)).toBe(raw[0]);

    // The chart reloads its bars, split-adjusted now.
    liveTape.current = [];
    act(() => { session.liveLoaded('split_adjusted'); });
    liveTape.current = SHORT;
    act(() => { session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(2);
    expect(loadTape.mock.calls[1][0]).toMatchObject({ priceTreatment: 'split_adjusted' });
    expect(session.getState()).toMatchObject({ status: 'loading', idx: -1 });
    const adjusted = BARS.map((b) => ({ ...b }));
    await act(async () => replies[1].resolve({ bars: adjusted, priceTreatment: 'split_adjusted' }));
    expect(drawnFrom(host)).toBe(adjusted[0]);
  });

  it('waits again for the new symbol\'s load after a switch', () => {
    const loadTape = vi.fn<ReplayTapeLoader>(() => new Promise(() => {}));
    const { session, liveTape } = setup({ live: SHORT, loadTape });
    act(() => session.setRequest(request(FEED)));
    expect(loadTape).toHaveBeenCalledTimes(1);
    liveTape.current = [];
    act(() => session.setContext({ symbol: 'MSFT', interval: '1day' }));
    act(() => { session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(1);
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(2);
    expect(loadTape.mock.calls[1][0]).toMatchObject({ symbol: 'MSFT', priceTreatment: 'raw' });
  });
});

describe('a window of one bar', () => {
  const COLORS = { track: '#111', playhead: '#fff', up: '#0f0', down: '#f00', drawdown: '#f00', band: '#00f', bandMuted: '#888' };

  it('offers no Play, and play() does not start a clock that never stops', () => {
    const { session } = setup({ live: BARS.slice(0, 1) });
    render(<ReplayTransport session={session} colors={COLORS} />);
    act(() => session.startPlain());
    expect(session.getState()).toMatchObject({ status: 'ready', lo: 0, hi: 0, idx: 0 });
    expect(screen.getByRole('button', { name: 'Play (Space)' })).toBeDisabled();
    act(() => session.play());
    act(() => session.toggle());
    expect(session.getState().playing).toBe(false);
  });

  it('stops at the end when it plays into the last bar', () => {
    const { session } = setup({ live: BARS.slice(0, 5) });
    act(() => session.startPlain());
    act(() => session.seek(3));
    act(() => session.play());
    for (let i = 0; i < 20; i++) act(() => { vi.advanceTimersByTime(100); });
    expect(session.getState()).toMatchObject({ idx: 4, playing: false });
  });
});

describe('trade jumps at the window\'s edges', () => {
  // A fill at bar 200 opens the position before the window (210 to 240); one at bar 245 is after its end.
  const EDGES: ReplayFeed = {
    ...FEED,
    fills: { time: [at(200), at(215), at(225), at(245)], symbol: [0, 0, 0, 0], qty: [5, 5, -10, 5] },
  };

  it.each([
    ['a short fetched tape', { live: BARS.slice(235), loadTape: () => Promise.resolve({ bars: BARS.slice(0, 241) }) }],
    ['a long live tape', { live: BARS }],
  ])('offers only the trades inside it on %s', async (_, options) => {
    const { session } = setup(options);
    render(<ReplayTransport session={session} colors={{ track: '#111', playhead: '#fff', up: '#0f0', down: '#f00', drawdown: '#f00', band: '#00f', bandMuted: '#888' }} />);
    act(() => session.setRequest(request(EDGES)));
    await act(async () => {});
    expect(session.getState()).toMatchObject({ status: 'ready', lo: 210, hi: 240, hasPrevTrade: false, hasNextTrade: true });
    act(() => session.jumpTrade(1));
    act(() => session.jumpTrade(1));
    expect(session.getState()).toMatchObject({ idx: 225, hasPrevTrade: true, hasNextTrade: false });
    expect(screen.getByRole('button', { name: /Next trade/ })).toBeDisabled();
    act(() => session.jumpTrade(1));
    expect(session.getState().idx).toBe(225);
    act(() => session.jumpTrade(-1));
    expect(session.getState()).toMatchObject({ idx: 215, hasPrevTrade: false });
    expect(screen.getByRole('button', { name: /Previous trade/ })).toBeDisabled();
    // The fill after the end is in nothing, and the footnote counts it.
    act(() => session.seek(240));
    expect(session.getState().coverage).toEqual({ late: null, past: null, beyond: { count: 1, end: expect.any(Number) } });
  });
});

describe('the playhead\'s moment over a change of chart', () => {
  const FIVE = 300;
  /** 5-minute bars of `[open, close)` on each of the January 2024 `days`, on the chart's clock. */
  const sessions = (days: number[], [open, close]: [string, string]): ChartBar[] => days.flatMap((day) => {
    const on = (hhmm: string) => Date.UTC(2024, 0, day, Number(hhmm.slice(0, 2)), Number(hhmm.slice(3))) / 1000;
    return Array.from({ length: (on(close) - on(open)) / FIVE }, (_, i) => ({ time: on(open) + i * FIVE, open: 100, high: 101, low: 99, close: 100, volume: 1 }));
  });
  const WEEK = [2, 3, 4, 5, 8, 9, 10, 11];
  const NY = sessions(WEEK, ['09:30', '16:00']);
  const HK = sessions(WEEK, ['09:30', '16:00']);
  const UTC = sessions([2, 3, 4, 5, 6, 7, 8, 9, 10, 11], ['00:00', '24:00']);
  const NY_DAYS: ChartBar[] = Array.from({ length: 250 }, (_, i) => ({ time: Date.UTC(2024, 0, 10) / 1000 - (249 - i) * DAY, open: 100, high: 101, low: 99, close: 100, volume: 1 }));
  const wall = (day: number, hhmm: string) => Date.UTC(2024, 0, day, Number(hhmm.slice(0, 2)), Number(hhmm.slice(3))) / 1000;

  /** The account starts Jan 8 at 10:00 in New York, and buys a Hong Kong listing at its next open. */
  const INTRADAY: ReplayFeed = {
    title: 'Run', interval: '5min', start: wall(8, '15:00'), end: wall(9, '20:00'), symbols: ['AAPL', '0700.HK'],
    fills: { time: [wall(9, '01:30')], symbol: [1], qty: [2] },
    ledger: { time: [wall(8, '15:00'), wall(9, '01:30')], equity: [1000, 1800] },
    holdings: { '0700.HK': { qty: [0, 2] } },
  };
  function on(feed: ReplayFeed, live: ChartBar[], interval = '5min') {
    const ctx = setup({ live });
    const go = (symbol: string, bars: ChartBar[], to = interval) => {
      ctx.liveTape.current = [];
      act(() => ctx.session.setContext({ symbol, interval: to }));
      ctx.liveTape.current = bars;
      act(() => { ctx.session.liveLoaded(undefined); ctx.session.redraw(); });
    };
    act(() => ctx.session.setContext({ symbol: 'AAPL', interval }));
    act(() => { ctx.session.liveLoaded(undefined); ctx.session.setRequest(request(feed)); });
    return { ...ctx, go };
  }

  it('shows no fill or figure of a venue\'s next session, and comes back to where it was', () => {
    const { session, go } = on(INTRADAY, NY);
    expect(session.getState()).toMatchObject({ time: wall(8, '10:00'), readout: { equity: 1000 } });
    // Hong Kong is shut until 10½ hours later: its last bar before, with nothing of the account on it yet.
    go('0700.HK', HK);
    expect(session.getState()).toMatchObject({ status: 'ready', time: wall(8, '15:55'), readout: null });
    expect(session.getMarkers()).toEqual([]);
    // A pair on UTC's clock, then New York again: the same instant.
    go('BTC-USD', UTC);
    go('AAPL', NY);
    expect(session.getState().time).toBe(wall(8, '10:00'));
    // From before the window, back stays and forward goes to its first bar.
    go('0700.HK', HK);
    act(() => session.stepBy(-1));
    expect(session.getState().time).toBe(wall(8, '15:55'));
    act(() => session.stepBy(1));
    expect(session.getState()).toMatchObject({ time: wall(9, '09:30'), readout: { equity: 1800 } });
  });

  const HK_DAYS = NY_DAYS;
  const SOLD: ReplayFeed = {
    title: 'Run', interval: '5min', start: wall(5, '14:30'), end: wall(9, '20:00'), symbols: ['AAPL', '0700.HK'],
    fills: { time: [wall(9, '18:30')], symbol: [0], qty: [1] }, ledger: { time: [wall(5, '14:30'), wall(9, '18:30')], equity: [1000, 2000] },
  };

  it('puts an instant on a daily bar no later than it, whichever venue it was picked on', () => {
    const { session, go } = on(SOLD, NY);
    go('0700.HK', HK);
    act(() => session.seek(session.getState().lo));
    while (session.getState().time! < wall(9, '09:30')) act(() => session.stepBy(1));
    // 09:30 on the 9th in Hong Kong is the evening of the 8th in New York, a day before the fill.
    go('AAPL', NY_DAYS, '1day');
    expect(session.getState()).toMatchObject({ time: wall(8, '00:00'), readout: { equity: 1000 } });
    expect(session.getMarkers()).toEqual([]);
    // The other way, an afternoon in New York is a date Hong Kong has not opened on.
    go('AAPL', NY, '5min');
    act(() => session.stepBy(-1));
    expect(session.getState().time).toBe(wall(8, '15:50'));
    go('0700.HK', HK_DAYS, '1day');
    expect(session.getState().time).toBe(wall(8, '00:00'));
  });

  it('takes a seek to the bar already shown as the reader\'s choice of it', () => {
    const { session, go } = on(INTRADAY, NY);
    act(() => session.stepBy(1));
    go('AAPL', NY_DAYS, '1day');
    act(() => session.seek(session.getState().lo));
    go('AAPL', NY, '5min');
    expect(session.getState().time).toBe(wall(8, '15:55'));
  });

  it('keeps the whole of a date it was on when daily bars turn into minutes, and the minute when they turn back', () => {
    const daily: ReplayFeed = {
      title: 'Run', interval: '1day', start: wall(8, '00:00'), end: wall(10, '00:00'), symbols: ['AAPL'],
      fills: { time: [], symbol: [], qty: [] }, ledger: { time: [wall(8, '00:00'), wall(9, '00:00'), wall(10, '00:00')], equity: [1000, 1100, 1200] },
    };
    const { session, go } = on(daily, NY_DAYS, '1day');
    act(() => session.stepBy(1));
    expect(session.getState()).toMatchObject({ time: wall(9, '00:00'), readout: { equity: 1100 } });
    go('AAPL', NY, '5min');
    expect(session.getState()).toMatchObject({ time: wall(9, '15:55'), readout: { equity: 1100 } });
    // Mid-session of the 10th, the 9th's figures still stand; a daily bar and back is the same minute.
    act(() => session.stepBy(5));
    expect(session.getState()).toMatchObject({ time: wall(10, '09:50'), readout: { equity: 1100 } });
    go('AAPL', NY_DAYS, '1day');
    go('AAPL', NY, '5min');
    expect(session.getState()).toMatchObject({ time: wall(10, '09:50'), readout: { equity: 1100 } });
  });
});

describe('the price basis its own bars come on', () => {
  it('is what the lines are laid on, where the chart has no bars to say one', async () => {
    // Bought before the window at 100; the 2:1 split comes after it.
    const f: ReplayFeed = {
      ...FEED, splits: { symbol: [0], time: [at(245)], ratio: [2] },
      holdings: { AAPL: { qty: [10, 10, 10], avgCost: [100, 100, 100] } },
    };
    const cost = async (priceTreatment: string) => {
      const { session } = setup({ live: [], loadTape: () => Promise.resolve({ bars: BARS, priceTreatment }) });
      act(() => session.setRequest(request(f)));
      await act(async () => {});
      return session.getState().readout?.position?.chartCost;
    };
    expect(await cost('raw')).toBe(100);
    expect(await cost('split_adjusted')).toBe(50);
    expect(await cost('dividend_adjusted')).toBeNull();
  });
});

describe('what a replay forgets when its chart or feed changes', () => {
  const SHORT = BARS.slice(100);
  const failing = async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    const loadTape = vi.fn<ReplayTapeLoader>(() => Promise.reject(new Error('down')));
    const ctx = setup({ live: SHORT, loadTape });
    act(() => ctx.session.setRequest(request(FEED)));
    await act(async () => {});
    act(() => { ctx.session.redraw(); });
    expect(loadTape).toHaveBeenCalledTimes(1);
    return { ...ctx, loadTape };
  };

  it('asks for bars that failed again for another feed over the same dates', async () => {
    const { session, loadTape } = await failing();
    await act(async () => session.setRequest(request(FEED_B)));
    expect(loadTape).toHaveBeenCalledTimes(2);
  });

  it('asks for them again once the chart has been elsewhere', async () => {
    const { session, liveTape, loadTape } = await failing();
    // A symbol whose own bars cover the window, so nothing is asked for it.
    for (const [symbol, bars, asked] of [['MSFT', BARS, 1], ['AAPL', SHORT, 2]] as const) {
      liveTape.current = bars;
      act(() => session.setContext({ symbol, interval: '1day' }));
      await act(async () => { session.liveLoaded(undefined); session.redraw(); });
      expect(loadTape).toHaveBeenCalledTimes(asked);
    }
  });

  it('asks for no bars of its own while the chart reads its again', () => {
    const loadTape = vi.fn<ReplayTapeLoader>(() => new Promise(() => {}));
    const { session, liveTape } = setup({ loadTape });
    act(() => session.setRequest(request(FEED)));
    liveTape.current = [];
    act(() => session.liveCleared());
    act(() => { session.redraw(); });
    expect(loadTape).not.toHaveBeenCalled();
    expect(session.getState().status).toBe('loading');
  });

  it('keeps the date of a daily chart on a venue whose midnight is another day', () => {
    const { session } = setup();
    act(() => { session.setContext({ symbol: '0700.HK', interval: '1day' }); session.liveLoaded(undefined); session.startPlain(); session.seek(100); });
    act(() => session.setContext({ symbol: 'AAPL', interval: '1day' }));
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    expect(session.getState().time).toBe(BARS[100].time);
  });
});

it('labels a daily rebalancer\'s markers only where they have room', () => {
  const days = Array.from({ length: 6 }, (_, i) => 212 + i);
  const { session } = setup();
  act(() => session.setRequest(request({ ...FEED, holdings: undefined, fills: { time: days.map(at), symbol: days.map(() => 0), qty: days.map(() => 1) } })));
  act(() => session.seek(220));
  expect(session.getMarkers().map((m) => m.text)).toEqual(['', '', '', '', '', '+1']);
});

describe('an account still going on', () => {
  const OPEN: ReplayFeed = { ...FEED, open: { since: at(240), asOf: at(240), refresh: 60 } };
  const later = (end: number): ReplayFeed => ({ ...OPEN, end: at(end), open: { since: at(end), asOf: at(end), refresh: 60 } });
  /** Its own bars through bar `to`, new objects, so a draw tells them from the chart's. */
  const own = (to: number) => bars(to + 1);
  /** The bars an update brings: bar `from` again, its close moved on, and the ones after it to `to`. */
  const newer = (from: number, to: number) => bars(to - from + 1, 100, from).map((b, k) => (k === 0 ? { ...b, close: 999 } : b));

  /** A loader that answers each ask when the test says, in the order asked. */
  function scripted() {
    const asks: { ask: Parameters<ReplayTapeLoader>[0]; reply: ReturnType<typeof deferred<ReplayTape>> }[] = [];
    const loadTape = vi.fn<ReplayTapeLoader>((ask) => {
      const reply = deferred<ReplayTape>();
      asks.push({ ask, reply });
      return reply.promise;
    });
    return { loadTape, asks };
  }
  async function started(live = BARS) {
    const loader = scripted();
    const ctx = setup({ live, loadTape: loader.loadTape });
    act(() => ctx.session.setRequest(request(OPEN)));
    await act(async () => loader.asks[0].reply.resolve({ bars: own(240) }));
    return { ...ctx, ...loader };
  }
  const update = (session: ReplaySession, end: number) => act(() => session.setRequest(request(later(end))));
  const times = (shown: ChartBar[]) => shown.map((b) => b.time);

  it('plays bars of its own, never the chart\'s, and keeps them out of the shared cache', async () => {
    const { host, asks } = await started();
    expect(asks[0].ask).toMatchObject({ fresh: 'whole' });
    expect(drawnFrom(host)).not.toBe(BARS[0]);
    expect(drawnFrom(host)).toEqual(BARS[0]);
  });

  it('joins what an update brings to its own bars, with none lost between', async () => {
    // The chart's bars stop short of the window's end; its own reach it.
    const { host, session, asks } = await started(BARS.slice(0, 239));
    act(() => session.seek(236));
    update(session, 247);
    expect(asks[1].ask).toMatchObject({ fresh: 'tail', start: BARS[240].time });
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 247) }));
    const shown = host.draw.mock.lastCall![0];
    expect(times(shown)).toEqual(times(bars(248)).slice(0, 237));
    expect(session.getState()).toMatchObject({ idx: 236, hi: 247 });
    act(() => session.seek(247));
    expect(times(host.step.mock.lastCall![0])).toEqual(times(bars(248)));
  });

  it('keeps the playhead, the view and the bars drawn', async () => {
    const chart = fakeChart({ from: 150, to: 230 }, () => 241);
    const loader = scripted();
    const { host, session, states } = setup({ chart, loadTape: loader.loadTape });
    act(() => session.setRequest(request(OPEN)));
    await act(async () => loader.asks[0].reply.resolve({ bars: own(240) }));
    act(() => session.seek(220));
    const view = chart.timeScale().getVisibleLogicalRange();
    states.length = 0;
    host.draw.mockClear();
    update(session, 245);
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 220, feed: later(245) });
    expect(states.every((s) => s.status === 'ready' && s.idx === 220)).toBe(true);
    expect(host.draw.mock.calls.every(([shown]) => shown.length === 221)).toBe(true);
    expect(chart.timeScale().getVisibleLogicalRange()).toEqual(view);
  });

  it('moves a playhead at the end on with it, the newest bar replaced rather than doubled', async () => {
    const { host, session, asks } = await started();
    act(() => session.seek(240));
    update(session, 242);
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    const shown = host.draw.mock.lastCall![0];
    expect(shown).toHaveLength(243);
    expect(new Set(times(shown)).size).toBe(243);
    expect(shown[240].close).toBe(999);
    expect(session.getState()).toMatchObject({ idx: 242, hi: 242 });
  });

  it('starts again for another account', async () => {
    const { session, asks } = await started();
    act(() => session.seek(230));
    act(() => session.setRequest({ ...request(later(245)), account: 'run-14' }));
    expect(asks).toHaveLength(2);
    expect(asks[1].ask.fresh).toBe('whole');
    await act(async () => asks[1].reply.resolve({ bars: own(245) }));
    expect(session.getState()).toMatchObject({ idx: 245, hi: 245 });
    // One that is over opens at its start.
    const { open: _open, ...over } = later(245);
    act(() => session.setRequest({ ...request(over), account: 'run-15' }));
    await act(async () => asks[2]?.reply.resolve({ bars: own(245) }));
    expect(session.getState()).toMatchObject({ idx: 210 });
  });

  it('opens at its start where it stopped before its first bars came', async () => {
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest(request(OPEN)));
    const { open: _open, ...stopped } = later(241);
    act(() => session.setRequest(request(stopped)));
    for (const { reply } of loader.asks) await act(async () => reply.resolve({ bars: own(241) }));
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 210 });
  });

  it('starts again for another account that reads just as this one', async () => {
    const { session, asks } = await started();
    act(() => session.seek(230));
    // A source may hand both the one object.
    act(() => session.setRequest({ ...request(OPEN), account: 'run-14' }));
    expect(asks[1].ask).toMatchObject({ fresh: 'whole' });
    expect(session.getState()).toMatchObject({ status: 'loading', idx: -1 });
  });

  it('keeps its place when the account is renamed', async () => {
    const { session } = await started();
    act(() => session.seek(230));
    act(() => session.setRequest(request({ ...later(241), title: 'Run #12, renamed' })));
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 230, feed: { title: 'Run #12, renamed' } });
  });

  it('keeps one update in flight, and asks for the newest end once it settles', async () => {
    const { host, session, asks } = await started();
    update(session, 242);
    update(session, 244);
    update(session, 246);
    expect(asks).toHaveLength(2);
    expect(asks[1].ask.signal?.aborted).toBe(false);
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    expect(times(host.draw.mock.lastCall![0]).length).toBeGreaterThan(0);
    expect(asks).toHaveLength(3);
    expect(asks[2].ask).toMatchObject({ fresh: 'tail', start: BARS[242].time });
    expect(asks[2].ask.end).toBe(asks[0].ask.end + 6 * DAY);
  });

  it('reads the whole tape again when an update comes on another basis', async () => {
    const { session, asks } = await started();
    update(session, 242);
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242), priceTreatment: 'raw' }));
    expect(asks).toHaveLength(3);
    expect(asks[2].ask.fresh).toBe('whole');
    await act(async () => asks[2].reply.resolve({ bars: own(242), priceTreatment: 'raw' }));
    update(session, 244);
    expect(asks[3].ask).toMatchObject({ fresh: 'tail', priceTreatment: 'raw' });
    await act(async () => asks[3].reply.reject(new ReplayTapeError('basis', 'split_adjusted against raw')));
    expect(asks).toHaveLength(5);
    expect(asks[4].ask.fresh).toBe('whole');
  });

  it('holds a tape read again on another basis to no basis, not to the one its first bars were asked for on', async () => {
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => { session.liveLoaded('raw'); session.setRequest(request(OPEN)); });
    expect(loader.asks[0].ask).toMatchObject({ fresh: 'whole', priceTreatment: 'raw' });
    await act(async () => loader.asks[0].reply.resolve({ bars: own(240), priceTreatment: 'raw' }));
    update(session, 242);
    await act(async () => loader.asks[1].reply.reject(new ReplayTapeError('basis', 'split_adjusted against raw')));
    expect(loader.asks[2].ask).toMatchObject({ fresh: 'whole' });
    expect(loader.asks[2].ask.priceTreatment).toBeUndefined();
    await act(async () => loader.asks[2].reply.resolve({ bars: own(242), priceTreatment: 'split_adjusted' }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 242 });
    update(session, 244);
    expect(loader.asks[3].ask).toMatchObject({ fresh: 'tail', priceTreatment: 'split_adjusted' });
  });

  it('brings an update that came while its bars loaded once they are in', async () => {
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest(request(OPEN)));
    update(session, 245);
    expect(loader.asks).toHaveLength(1);
    await act(async () => loader.asks[0].reply.resolve({ bars: own(240) }));
    expect(loader.asks[1].ask).toMatchObject({ fresh: 'tail', start: BARS[240].time });
    await act(async () => loader.asks[1].reply.resolve({ bars: newer(240, 245) }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 245 });
  });

  it('asks again on the next update for bars that failed to load', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest(request(OPEN)));
    await act(async () => loader.asks[0].reply.reject(new Error('upstream down')));
    expect(session.getState()).toMatchObject({ status: 'error', error: 'bars' });
    update(session, 245);
    expect(loader.asks).toHaveLength(2);
    expect(loader.asks[1].ask.fresh).toBe('whole');
    await act(async () => loader.asks[1].reply.resolve({ bars: own(245) }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 245 });
    warn.mockRestore();
  });

  it('keeps what is drawn when an update fails, and says its prices are behind until one is read', async () => {
    const { session, asks } = await started();
    act(() => session.seek(235));
    update(session, 242);
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    await act(async () => asks[1].reply.reject(new Error('upstream down')));
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
    expect(session.getState()).toMatchObject({ status: 'ready', error: null, idx: 235, feed: later(242), stale: 'prices' });
    // The feed's own failure is told first: its records are what the figures are from.
    act(() => session.setRequest({ ...request(later(242)), stale: true }));
    expect(session.getState().stale).toBe('records');
    update(session, 244);
    expect(session.getState().stale).toBe('prices');
    await act(async () => asks[2].reply.resolve({ bars: newer(240, 244) }));
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 235, hi: 244, stale: null });
  });

  it('keeps its own bars once the account stops', async () => {
    const { host, session, asks } = await started();
    act(() => session.setRequest(request({ ...later(242), open: undefined })));
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    expect(drawnFrom(host)).not.toBe(BARS[0]);
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 242 });
  });

  it('takes nothing from an update asked of a tape since read again on the chart\'s new basis', async () => {
    const { host, session, asks } = await started();
    update(session, 242);
    expect(asks[1].ask).toMatchObject({ fresh: 'tail' });
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    expect(asks[2].ask).toMatchObject({ priceTreatment: 'raw' });
    await act(async () => asks[2].reply.resolve({ bars: own(242), priceTreatment: 'raw' }));
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 242 });
    expect(asks).toHaveLength(3);
    act(() => session.seek(242));
    expect(host.draw.mock.lastCall![0][240].close).not.toBe(999);
  });

  it('does not wait for an update of a tape it has let go of', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const { session, asks } = await started();
    update(session, 242);
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    expect(asks[1].ask.signal?.aborted).toBe(true);
    await act(async () => asks[2].reply.resolve({ bars: own(242), priceTreatment: 'raw' }));
    update(session, 244);
    expect(asks[3].ask).toMatchObject({ fresh: 'tail', start: BARS[242].time, priceTreatment: 'raw' });
    await act(async () => asks[1].reply.reject(new Error('upstream down')));
    await act(async () => asks[3].reply.resolve({ bars: newer(242, 244), priceTreatment: 'raw' }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 244 });
    expect(warn).not.toHaveBeenCalled();
    warn.mockRestore();
  });

  it('reads its bars afresh on coming back to a symbol', async () => {
    const { session, asks } = await started();
    for (const symbol of ['MSFT', 'AAPL']) {
      act(() => session.setContext({ symbol, interval: '1day' }));
      act(() => { session.liveLoaded(undefined); session.redraw(); });
      expect(asks[asks.length - 1].ask).toMatchObject({ symbol, fresh: 'whole' });
      await act(async () => asks[asks.length - 1].reply.resolve({ bars: own(240) }));
    }
    expect(asks).toHaveLength(3);
  });

  it('reads its bars once more when the first read fails while the last update waits', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest(request(OPEN)));
    // The account stops before its bars are in: its feed is read no more.
    act(() => session.setRequest(request({ ...later(245), open: undefined })));
    await act(async () => loader.asks[0].reply.reject(new Error('upstream down')));
    expect(loader.asks).toHaveLength(2);
    expect(loader.asks[1].ask.fresh).toBe('whole');
    // Once: a source that keeps failing is not asked on and on.
    await act(async () => loader.asks[1].reply.reject(new Error('upstream down')));
    await act(async () => { vi.advanceTimersByTime(600_000); });
    expect(loader.asks).toHaveLength(2);
    expect(session.getState()).toMatchObject({ status: 'error', error: 'bars' });
    warn.mockRestore();
  });

  it('waits for the chart to load its bars again before that one more read', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest(request(OPEN)));
    act(() => session.setRequest(request({ ...later(245), open: undefined })));
    act(() => session.liveCleared());
    await act(async () => loader.asks[0].reply.reject(new Error('upstream down')));
    expect(loader.asks).toHaveLength(1);
    expect(session.getState()).toMatchObject({ status: 'loading' });
    act(() => { session.liveLoaded(undefined); session.redraw(); });
    await act(async () => loader.asks[1].reply.resolve({ bars: own(245) }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 245 });
    warn.mockRestore();
  });

  it('asks a few more times for the last bars of an account that stopped before they were in', async () => {
    const { session, asks } = await started();
    act(() => session.setRequest(request({ ...later(245), open: undefined })));
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    expect(asks).toHaveLength(2);
    // At the pace the feed was read.
    await act(async () => { vi.advanceTimersByTime(59_000); });
    expect(asks).toHaveLength(2);
    await act(async () => { vi.advanceTimersByTime(1_000); });
    expect(asks[2].ask).toMatchObject({ fresh: 'tail', start: BARS[242].time });
    await act(async () => asks[2].reply.resolve({ bars: newer(242, 242) }));
    await act(async () => { vi.advanceTimersByTime(60_000); });
    await act(async () => asks[3].reply.resolve({ bars: newer(242, 243) }));
    await act(async () => { vi.advanceTimersByTime(60_000); });
    await act(async () => asks[4].reply.resolve({ bars: newer(243, 243) }));
    await act(async () => { vi.advanceTimersByTime(600_000); });
    expect(asks).toHaveLength(5);
    expect(session.getState().hi).toBe(243);
  });

  it('asks again when the last update of an account that stopped fails over a bar still forming', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const { session, asks } = await started();
    act(() => session.setRequest(request({ ...later(240), open: undefined })));
    await act(async () => asks[1].reply.reject(new Error('upstream down')));
    expect(session.getState().stale).toBe('prices');
    await act(async () => { vi.advanceTimersByTime(60_000); });
    expect(asks).toHaveLength(3);
    await act(async () => asks[2].reply.resolve({ bars: newer(240, 240) }));
    expect(session.getState().stale).toBeNull();
    await act(async () => { vi.advanceTimersByTime(600_000); });
    expect(asks).toHaveLength(3);
    warn.mockRestore();
  });

  it('says its prices are behind while the newest records have no bar yet, not while one is on its way', async () => {
    const { session, asks } = await started();
    act(() => session.seek(240));
    const ahead = (end: number): ReplayFeed => { const f = later(end); return { ...f, ledger: { time: [...f.ledger.time, at(end)], equity: [...f.ledger.equity, 12345 + end] }, holdings: undefined }; };
    act(() => session.setRequest(request(ahead(242))));
    expect(session.getState()).toMatchObject({ coverage: { past: { count: 1 } }, stale: null });
    await act(async () => asks[1].reply.resolve({ bars: [] }));
    expect(session.getState()).toMatchObject({ hi: 240, stale: 'prices' });
    // Still behind while the next ask is out.
    act(() => session.setRequest(request(ahead(243))));
    expect(session.getState().stale).toBe('prices');
    await act(async () => asks[2].reply.resolve({ bars: newer(240, 243) }));
    expect(session.getState()).toMatchObject({ hi: 243, stale: null });
  });

  it('is still behind after an answer with no bars, which refreshes none', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const { session, asks } = await started();
    const read = (updatedAt: number) => act(() => session.setRequest({ ...request(OPEN), updatedAt }));
    read(1);
    await act(async () => asks[1].reply.reject(new Error('upstream down')));
    read(2);
    await act(async () => asks[2].reply.resolve({ bars: [] }));
    expect(session.getState().stale).toBe('prices');
    read(3);
    await act(async () => asks[3].reply.resolve({ bars: newer(240, 240) }));
    expect(session.getState().stale).toBeNull();
    warn.mockRestore();
  });

  it('leaves the pace of an account behind: a plain replay after it stays where it was put', async () => {
    const { session, liveTape } = await started();
    act(() => session.setRequest(null));
    act(() => session.startPlain());
    act(() => session.seek(session.getState().hi));
    const { idx } = session.getState();
    liveTape.current = own(liveTape.current.length + 2);
    act(() => { session.redraw(); });
    expect(session.getState()).toMatchObject({ mode: 'plain', idx });
  });

  it('does not ask for late bars that a tape read again has brought', async () => {
    const { session, asks } = await started();
    act(() => session.setRequest(request({ ...later(245), open: undefined })));
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    act(() => { session.liveLoaded('raw'); session.redraw(); });
    await act(async () => asks[2].reply.resolve({ bars: own(245), priceTreatment: 'raw' }));
    await act(async () => { vi.advanceTimersByTime(600_000); });
    expect(asks).toHaveLength(3);
    expect(session.getState().hi).toBe(245);
  });

  it('stops asking for late bars with the replay', async () => {
    const { session, asks } = await started();
    act(() => session.setRequest(request({ ...later(245), open: undefined })));
    await act(async () => asks[1].reply.resolve({ bars: newer(240, 242) }));
    act(() => session.setRequest(null));
    await act(async () => { vi.advanceTimersByTime(600_000); });
    expect(asks).toHaveLength(2);
  });

  it('asks for the newest bars on a newer read of the same feed', async () => {
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest({ ...request(OPEN), updatedAt: 1 }));
    await act(async () => loader.asks[0].reply.resolve({ bars: own(240) }));
    act(() => session.seek(230));
    act(() => session.setRequest({ ...request(OPEN), updatedAt: 2 }));
    expect(loader.asks[1]?.ask).toMatchObject({ fresh: 'tail', start: BARS[240].time });
    await act(async () => loader.asks[1].reply.resolve({ bars: newer(240, 240) }));
    expect(session.getState()).toMatchObject({ status: 'ready', idx: 230 });
  });

  it('reads bars that failed to load again on a newer read of the same feed', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const loader = scripted();
    const { session } = setup({ loadTape: loader.loadTape });
    act(() => session.setRequest({ ...request(OPEN), updatedAt: 1 }));
    await act(async () => loader.asks[0].reply.reject(new Error('upstream down')));
    act(() => session.setRequest({ ...request(OPEN), updatedAt: 2 }));
    expect(loader.asks[1]?.ask.fresh).toBe('whole');
    await act(async () => loader.asks[1].reply.resolve({ bars: own(240) }));
    expect(session.getState()).toMatchObject({ status: 'ready', hi: 240 });
    warn.mockRestore();
  });

  it('keeps its place over a newer read of a feed that has stopped', async () => {
    const loadTape = vi.fn<ReplayTapeLoader>(() => Promise.resolve({ bars: BARS }));
    const { session } = setup({ loadTape });
    act(() => session.setRequest({ ...request(FEED), updatedAt: 1 }));
    act(() => session.seek(225));
    act(() => session.setRequest({ ...request(FEED), updatedAt: 2 }));
    expect(session.getState().idx).toBe(225);
    expect(loadTape).not.toHaveBeenCalled();
  });

  it('says when an account still going on was priced, on the chart\'s clock', async () => {
    const { session } = await started();
    // 21:00 UTC is 17:00 in New York in August.
    expect(session.getState().openAsOf).toBe(at(240) - 4 * 3600);
    act(() => session.setRequest(request(FEED)));
    expect(session.getState().openAsOf).toBeNull();
  });
});

describe('the end of an account still going on, over a change of chart', () => {
  const wall = (hhmm: string) => Date.UTC(2024, 0, 8, Number(hhmm.slice(0, 2)), Number(hhmm.slice(3))) / 1000;
  /** Bars every `step` seconds from `open` up to `close`, on the chart's clock (New York). */
  const every = (step: number, open: string, close: string): ChartBar[] => Array.from(
    { length: Math.ceil((wall(close) - wall(open)) / step) },
    (_, i) => ({ time: wall(open) + i * step, open: 100, high: 101, low: 99, close: 100, volume: 1 }),
  );
  // 10:00 to 11:00 in New York, in January (UTC-5).
  const feed = (end: string): ReplayFeed => ({
    title: 'Run', interval: '1min', start: wall('15:00'), end: wall(end), symbols: ['AAPL'],
    fills: { time: [], symbol: [], qty: [] }, ledger: { time: [wall('15:00')], equity: [1000] },
    open: { since: wall(end), asOf: wall(end), refresh: 60 },
  });

  it('asks again for the last bar alone, and no more once it is in', async () => {
    const loadTape = vi.fn<ReplayTapeLoader>();
    // Through 10:59 at first; the 11:00 bar, which holds the feed's end, is a minute late.
    loadTape.mockResolvedValueOnce({ bars: every(60, '09:30', '11:00') }).mockResolvedValueOnce({ bars: every(60, '10:59', '11:00') })
      .mockResolvedValue({ bars: every(60, '10:59', '11:01') });
    const { session } = setup({ live: [], loadTape });
    act(() => session.setContext({ symbol: 'AAPL', interval: '1min' }));
    await act(async () => { session.liveLoaded(undefined); });
    await act(async () => session.setRequest(request(feed('16:00'))));
    await act(async () => session.setRequest(request({ ...feed('16:00'), open: undefined })));
    expect(loadTape).toHaveBeenCalledTimes(2);
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(loadTape).toHaveBeenCalledTimes(3);
    act(() => session.seek(session.getState().hi));
    expect(session.getState().time).toBe(wall('11:00'));
    await act(async () => { await vi.advanceTimersByTimeAsync(600_000); });
    expect(loadTape).toHaveBeenCalledTimes(3);
  });

  it('keeps a playhead short of the end where it was, though a coarser chart puts it on the last bar', async () => {
    const loadTape = vi.fn<ReplayTapeLoader>(({ interval, fresh }) => {
      if (interval === '1hour') return Promise.resolve({ bars: fresh === 'tail' ? every(3600, '10:30', '11:30') : every(3600, '09:30', '11:30') });
      return Promise.resolve({ bars: every(60, '09:30', '11:01') });
    });
    const ctx = setup({ live: [], loadTape });
    const go = async (interval: string) => {
      act(() => ctx.session.setContext({ symbol: 'AAPL', interval }));
      await act(async () => { ctx.session.liveLoaded(undefined); ctx.session.redraw(); });
    };
    await go('1min');
    await act(async () => ctx.session.setRequest(request(feed('16:00'))));
    const at1040 = every(60, '09:30', '11:01').findIndex((b) => b.time === wall('10:40'));
    act(() => ctx.session.seek(at1040));
    expect(ctx.session.getState().time).toBe(wall('10:40'));
    await go('1hour');
    expect(ctx.session.getState().time).toBe(wall('10:30'));
    // A poll while there.
    await act(async () => ctx.session.setRequest(request(feed('16:01'))));
    await go('1min');
    expect(ctx.session.getState().time).toBe(wall('10:40'));
  });
});

describe('the change of an intraday bar', () => {
  const hour = (day: string, hh: number, close: number): ChartBar => ({ time: Date.parse(`${day}T00:00:00Z`) / 1000 + hh * 3600, open: close, high: close, low: close, close, volume: 1 });
  const HOURS = [
    hour('2026-12-18', 14, 341), hour('2026-12-18', 15, 340.6),
    hour('2026-12-21', 9, 348), hour('2026-12-21', 10, 349.6), hour('2026-12-21', 11, 349.2), hour('2026-12-21', 13, 349.2),
    hour('2026-12-22', 9, 351),
  ];
  function on() {
    const ctx = setup({ live: HOURS, settled: false });
    act(() => { ctx.session.setContext({ symbol: '0700.HK', interval: '1hour' }); ctx.session.liveLoaded('split_adjusted'); ctx.session.startPlain(); });
    const before = (i: number) => { act(() => ctx.session.seek(i)); return ctx.session.getState().quote?.prevClose; };
    return { ...ctx, before };
  }

  it('is measured from the session before, forward and back within the day and over to the next', () => {
    const { before } = on();
    expect([2, 3, 4, 5, 4, 3, 2].map(before)).toEqual(Array(7).fill(340.6));
    expect(before(6)).toBe(349.2);
    expect(before(5)).toBe(340.6);
    expect(before(1)).toBeNull();
  });

  it('is measured from the official close once it is read, of this symbol and on the bars\' basis alone', () => {
    const { session, before } = on();
    before(4);
    const days = [{ date: '2026-12-18', close: 340.8 }];
    for (const [closes, expected] of [
      [{ symbol: '0700.HK', days, priceTreatment: 'split_adjusted' }, 340.8],
      [{ symbol: '9988.HK', days, priceTreatment: 'split_adjusted' }, 340.6],
      [{ symbol: '0700.HK', days, priceTreatment: 'raw' }, 340.6],
      [{ symbol: '0700.HK', days }, 340.8],
      [null, 340.6],
    ] as const) {
      act(() => session.setDailyCloses(closes));
      expect(session.getState().quote?.prevClose).toBe(expected);
    }
  });
});
