import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { PriceScaleMode, type IChartApi, type LogicalRange } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { ReplaySession, restoreAxes, type ReplayHost } from '../ReplaySession';
import { ReplayTransport } from '../ReplayTransport';

const DAY = 86400;
const D0 = Date.UTC(2023, 0, 2) / 1000;
const bars = (count: number, base = 100, from = 0): ChartBar[] => Array.from({ length: count }, (_, k) => {
  const i = from + k;
  const close = base + i;
  return { time: D0 + i * DAY, open: close, high: close + 1, low: close - 1, close, volume: 1000 };
});
const BARS = bars(200);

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

/** A session on a chart showing `live`. */
function setup({ live = BARS, chart = null }: { live?: ChartBar[]; chart?: IChartApi | null } = {}) {
  const liveTape = { current: live };
  const host = hostSpy();
  const session = new ReplaySession({ chart: { current: chart }, liveTape });
  session.connect(host);
  session.setContext({ symbol: 'AAPL', interval: '1day' });
  return { host, session, liveTape };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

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
    liveTape.current = bars(200, 100, 500);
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
    act(() => session.seek(195));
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
});

describe('a window of one bar', () => {
  const COLORS = { track: '#111', played: '#222', playhead: '#fff' };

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
