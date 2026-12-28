import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, fireEvent, render } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import type { IChartApi, ISeriesApi } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import type { ReplayFeed } from '../replayFeed';
import { createTestQueryClient } from '@/test/utils';
import { ChartReplayViewContext, useChartReplayView } from '../chartReplayView';
import { useChartReplay, type ChartReplay, type ReplayRequest } from '../useChartReplay';
import type { ReplaySession } from '../ReplaySession';
import type { ReplayTape } from '../replayTape';

const { fetchReplayTape } = vi.hoisted(() => ({ fetchReplayTape: vi.fn() }));
const { fetchStockData } = vi.hoisted(() => ({ fetchStockData: vi.fn() }));
vi.mock('@/lib/bars/legacyBars', async (importOriginal) => ({ ...(await importOriginal<typeof import('@/lib/bars/legacyBars')>()), fetchStockData }));
vi.mock('../replayTape', async (importOriginal) => ({ ...(await importOriginal<typeof import('../replayTape')>()), fetchReplayTape }));

const DAY = 86400;
const D0 = Date.UTC(2020, 0, 1) / 1000;
const bars = (count: number): ChartBar[] => Array.from({ length: count }, (_, i) => {
  const close = 100 + (i % 50);
  return { time: D0 + i * DAY, open: close, high: close + 1, low: close - 1, close, volume: 1000 };
});
const at = (bar: number) => D0 + bar * DAY + 21 * 3600;

const chartRef = { current: null as IChartApi | null };
const seriesRef = { current: null as ISeriesApi<'Candlestick'> | null };
const containerRef = { current: null as HTMLElement | null };

const renders = { chart: vi.fn(), legend: vi.fn() };
// The chart's writers, which these tests do not look at.
const HOST = { draw: () => {}, step: () => {}, sync: () => {}, restore: () => {} };
const made: { replay: ChartReplay | null } = { replay: null };
const keep = (replay: ChartReplay) => { made.replay = replay; };
const session = (): ReplaySession => made.replay!.session;

function Legend() {
  const view = useChartReplayView();
  renders.legend();
  return <span>{view?.status ?? 'live'}</span>;
}

// Stands in for MarketChart: calls the hook as it does, wires the session, says its
// first load came back (after the hook's effects, as the chart's load does) and
// provides the view to a legend.
function Chart({ request, liveTape, interval = '1day', hostActive, futureToggle, onReplay = keep }: {
  request: ReplayRequest | null; liveTape: { current: ChartBar[] }; interval?: string; hostActive?: boolean; futureToggle?: boolean; onReplay?: (replay: ChartReplay) => void;
}) {
  renders.chart();
  const replay = useChartReplay({
    request, symbol: 'AAPL', interval, theme: 'dark', chartRef, seriesRef, containerRef, liveTape, enabled: true, hostActive, futureToggle,
  });
  React.useLayoutEffect(() => replay.session.connect(HOST), [replay.session]);
  React.useEffect(() => {
    replay.session.liveLoaded('split_adjusted');
    replay.session.redraw();
  }, [replay.session]);
  React.useLayoutEffect(() => onReplay(replay));
  return (
    <ChartReplayViewContext.Provider value={replay.view}>
      <Legend />
      {replay.button}
      {replay.transport}
    </ChartReplayViewContext.Provider>
  );
}

function mount(request: ReplayRequest | null, liveTape: { current: ChartBar[] }) {
  const client = createTestQueryClient();
  const ui = (r: ReplayRequest | null) => <QueryClientProvider client={client}><Chart request={r} liveTape={liveTape} /></QueryClientProvider>;
  const view = render(ui(request));
  return { rerender: (r: ReplayRequest | null) => view.rerender(ui(r)) };
}

beforeEach(() => {
  renders.chart.mockClear();
  renders.legend.mockClear();
  fetchReplayTape.mockReset();
  fetchStockData.mockReset().mockResolvedValue({ data: [] });
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

describe('the chart under playback', () => {
  it('re-renders the legend every bar and the chart not at all over 100 frames', () => {
    mount(null, { current: bars(1000) });
    act(() => session().startPlain());
    act(() => session().setSpeed(32));
    act(() => session().play());
    const legendBefore = renders.legend.mock.calls.length;
    const chartBefore = renders.chart.mock.calls.length;
    const from = session().getState().idx;
    for (let frame = 0; frame < 100; frame++) act(() => { vi.advanceTimersByTime(16); });
    const moved = session().getState().idx - from;
    expect(moved).toBeGreaterThan(80);
    expect(renders.chart.mock.calls.length - chartBefore).toBe(0);
    expect(renders.legend.mock.calls.length - legendBefore).toBeGreaterThanOrEqual(50);
  });

  it('changes the view\'s shape far less often than the bar', () => {
    mount(null, { current: bars(1000) });
    const store = made.replay!.view;
    act(() => session().startPlain());
    act(() => session().setSpeed(32));
    let changes = 0;
    let last = store.get()?.shape;
    const unsubscribe = store.subscribe(() => {
      const shape = store.get()?.shape;
      if (shape !== last) changes++;
      last = shape;
    });
    const from = session().getState().idx;
    act(() => session().play());
    for (let frame = 0; frame < 100; frame++) act(() => { vi.advanceTimersByTime(16); });
    unsubscribe();
    const moved = session().getState().idx - from;
    expect(changes).toBeLessThan(moved / 4);
  });
});

describe('what the view says of the playhead', () => {
  it.each([['1day', '2020-01-02'], ['5min', '2020-01-02 09:35']])('names the bar of a %s chart as %s', (interval, at) => {
    const tape = bars(10).map((b) => ({ ...b, time: b.time + (interval === '1day' ? 0 : 9 * 3600 + 35 * 60) }));
    render(<QueryClientProvider client={createTestQueryClient()}><Chart request={null} liveTape={{ current: tape }} interval={interval} /></QueryClientProvider>);
    act(() => session().startPlain());
    act(() => session().stepBy(1 - session().getState().idx));
    expect(made.replay!.view.get()?.at).toBe(at);
  });
});

describe('the button that starts a replay', () => {
  it('lets go of the focus a click gives it, so Space plays rather than exits', () => {
    const view = render(<QueryClientProvider client={createTestQueryClient()}><Chart request={null} liveTape={{ current: bars(300) }} /></QueryClientProvider>);
    const button = view.getByRole('button', { name: /replay/i });
    button.focus();
    fireEvent.click(button, { detail: 1 });
    expect(button).not.toHaveFocus();
    expect(session().getState().active).toBe(true);
  });
});

describe('Show future and the baseline', () => {
  it('turns Show future off when the chart switches to the baseline, so the view says what is drawn', () => {
    const liveTape = { current: bars(300) };
    const client = createTestQueryClient();
    const ui = (futureToggle: boolean) => <QueryClientProvider client={client}><Chart request={null} liveTape={liveTape} futureToggle={futureToggle} /></QueryClientProvider>;
    const view = render(ui(true));
    act(() => session().startPlain());
    act(() => session().setShowFuture(true));
    expect(made.replay!.view.get()?.showFuture).toBe(true);

    view.rerender(ui(false));
    expect(session().getState().showFuture).toBe(false);
    expect(made.replay!.view.get()?.showFuture).toBe(false);
    expect(view.queryByRole('button', { name: 'Show future' })).toBeNull();

    // Back on candles, the toggle is offered again, off until asked for.
    view.rerender(ui(true));
    expect(session().getState().showFuture).toBe(false);
    expect(view.getByRole('button', { name: 'Show future' })).toHaveAttribute('aria-pressed', 'false');
  });
});

describe('a feed replay\'s own bars', () => {
  const FEED: ReplayFeed = {
    title: 'Run', interval: '1day', currency: 'USD', start: at(400), end: at(420), symbols: ['AAPL'],
    fills: { time: [], symbol: [], qty: [] }, ledger: { time: [at(400)], equity: [10000] },
  };

  it('reads them once, so leaving the replay and coming back reads nothing again', async () => {
    fetchReplayTape.mockResolvedValue({ bars: bars(500) });
    // The chart's own bars start well after the window.
    const liveTape = { current: bars(1000).slice(450) };
    const request = (): ReplayRequest => ({ account: 'run-12', feed: FEED, status: 'ready', onExit: () => {} });
    const { rerender } = mount(request(), liveTape);
    await act(async () => {});
    expect(session().getState()).toMatchObject({ status: 'ready', idx: 400 });

    rerender(null);
    expect(session().getState().active).toBe(false);
    rerender(request());
    await act(async () => {});
    expect(session().getState()).toMatchObject({ status: 'ready', idx: 400 });
    expect(fetchReplayTape).toHaveBeenCalledTimes(1);
  });

  it('reads nothing again on coming back to a symbol', async () => {
    fetchReplayTape.mockImplementation(() => Promise.resolve({ bars: bars(500), priceTreatment: 'split_adjusted' }));
    mount({ account: 'run-12', feed: FEED, status: 'ready', onExit: () => {} }, { current: bars(1000).slice(450) });
    await act(async () => {});
    for (const symbol of ['MSFT', 'AAPL']) {
      await act(async () => {
        session().setContext({ symbol, interval: '1day' });
        session().liveLoaded('split_adjusted');
        session().redraw();
      });
      expect(session().getState()).toMatchObject({ status: 'ready', idx: 400, symbol });
    }
    expect(fetchReplayTape.mock.calls.map(([ask]) => ask.symbol)).toEqual(['AAPL', 'MSFT']);
  });
});

it('reads the bars of an account still going on again each time, keeping none', async () => {
  fetchReplayTape.mockImplementation(() => Promise.resolve({ bars: bars(500) }));
  const feed: ReplayFeed = {
    title: 'Run', interval: '1day', currency: 'USD', start: at(400), end: at(420), symbols: ['AAPL'],
    fills: { time: [], symbol: [], qty: [] }, ledger: { time: [at(400)], equity: [10000] }, open: { since: at(420), asOf: at(420), refresh: 60 },
  };
  const request = (): ReplayRequest => ({ account: 'run-12', feed, status: 'ready', onExit: () => {} });
  const { rerender } = mount(request(), { current: bars(1000).slice(450) });
  await act(async () => {});
  expect(session().getState()).toMatchObject({ status: 'ready', idx: 400 });
  rerender(null);
  rerender(request());
  await act(async () => {});
  expect(session().getState()).toMatchObject({ status: 'ready', idx: 400 });
  expect(fetchReplayTape).toHaveBeenCalledTimes(2);
});

it('does not read bars that failed again, whatever the app retries', async () => {
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  fetchReplayTape.mockRejectedValue(new Error('cut short'));
  const client = createTestQueryClient();
  client.setDefaultOptions({ queries: { retry: 2, retryDelay: 0 } });
  const feed: ReplayFeed = {
    title: 'Run', interval: '1day', start: at(400), end: at(420), symbols: ['AAPL'],
    fills: { time: [], symbol: [], qty: [] }, ledger: { time: [at(400)], equity: [10000] },
  };
  const request: ReplayRequest = { account: 'run-12', feed, status: 'ready', onExit: () => {} };
  render(<QueryClientProvider client={client}><Chart request={request} liveTape={{ current: bars(1000).slice(450) }} /></QueryClientProvider>);
  for (let i = 0; i < 5; i++) await act(async () => { await vi.advanceTimersByTimeAsync(10); });
  expect(session().getState()).toMatchObject({ status: 'error', error: 'bars' });
  expect(fetchReplayTape).toHaveBeenCalledTimes(1);
});

describe('charts sharing a read of their bars', () => {
  const FEED: ReplayFeed = {
    title: 'Run', interval: '1day', currency: 'USD', start: at(400), end: at(420), symbols: ['AAPL'],
    fills: { time: [], symbol: [], qty: [] }, ledger: { time: [at(400)], equity: [10000] },
  };
  const request = (): ReplayRequest => ({ account: 'run-12', feed: FEED, status: 'ready', onExit: () => {} });

  function two() {
    let resolve!: (tape: ReplayTape) => void;
    const signals: AbortSignal[] = [];
    fetchReplayTape.mockImplementation(({ signal }: { signal: AbortSignal }) => {
      signals.push(signal);
      return new Promise<ReplayTape>((res) => { resolve = res; });
    });
    const client = createTestQueryClient();
    const a = { replay: null as ChartReplay | null };
    const b = { replay: null as ChartReplay | null };
    // The chart's own bars start well after the window.
    const chart = (into: typeof a) => render(
      <QueryClientProvider client={client}><Chart request={request()} liveTape={{ current: bars(1000).slice(450) }} onReplay={(r) => { into.replay = r; }} /></QueryClientProvider>,
    );
    return { a, b, first: chart(a), second: chart(b), signals, resolve: (tape: ChartBar[]) => resolve({ bars: tape }) };
  }

  it('keeps the read going for the other when one leaves while it is pending', async () => {
    const { b, first, signals, resolve } = two();
    await act(async () => {});
    expect(fetchReplayTape).toHaveBeenCalledTimes(1);
    expect(signals[0].aborted).toBe(false);

    first.unmount();
    expect(signals[0].aborted).toBe(false);
    await act(async () => resolve(bars(500)));
    expect(b.replay!.session.getState()).toMatchObject({ status: 'ready', idx: 400 });
  });

  it('cancels the read once the last of them leaves', async () => {
    const { first, second, signals } = two();
    await act(async () => {});
    first.unmount();
    second.unmount();
    expect(signals[0].aborted).toBe(true);
  });
});

describe('a chart kept mounted out of sight', () => {
  // Two thread views, each with a chart in replay; only one is on screen.
  function views(active: 'a' | 'b') {
    const client = createTestQueryClient();
    const a = { replay: null as ChartReplay | null };
    const b = { replay: null as ChartReplay | null };
    const ui = (front: 'a' | 'b') => (
      <QueryClientProvider client={client}>
        <Chart request={null} liveTape={{ current: bars(300) }} hostActive={front === 'a'} onReplay={(r) => { a.replay = r; }} />
        <Chart request={null} liveTape={{ current: bars(300) }} hostActive={front === 'b'} onReplay={(r) => { b.replay = r; }} />
      </QueryClientProvider>
    );
    const view = render(ui(active));
    act(() => { a.replay!.session.startPlain(); b.replay!.session.startPlain(); });
    return { a: a.replay!.session, b: b.replay!.session, show: (front: 'a' | 'b') => view.rerender(ui(front)) };
  }

  it('leaves the keys to the one in front, and pauses when it goes behind', () => {
    const { a, b, show } = views('a');
    fireEvent.keyDown(window, { key: ' ', code: 'Space' });
    expect(a.getState().playing).toBe(true);
    expect(b.getState().playing).toBe(false);

    show('b');
    expect(a.getState().playing).toBe(false);
    const at = a.getState().idx;
    fireEvent.keyDown(window, { key: ' ', code: 'Space' });
    expect(b.getState().playing).toBe(true);
    expect(a.getState()).toMatchObject({ playing: false, idx: at });
  });
});

describe('the daily closes an intraday replay is measured from', () => {
  const mounted = (interval: string) => {
    const client = createTestQueryClient();
    render(<QueryClientProvider client={client}><Chart request={null} liveTape={{ current: bars(300) }} interval={interval} /></QueryClientProvider>);
  };

  it('are read once a replay starts, not before', async () => {
    fetchStockData.mockResolvedValue({ data: bars(300).map((b) => ({ ...b, close: 7 })) });
    mounted('1hour');
    await act(async () => {});
    expect(fetchStockData).not.toHaveBeenCalled();
    act(() => session().startPlain());
    await act(async () => { await vi.advanceTimersByTimeAsync(10); });
    expect(fetchStockData).toHaveBeenCalledTimes(1);
    expect(fetchStockData.mock.calls[0].slice(0, 2)).toEqual(['AAPL', '1day']);
    expect(session().getState().quote?.prevClose).toBe(7);
  });

  it('are not read for a daily chart', async () => {
    mounted('1day');
    act(() => session().startPlain());
    await act(async () => { await vi.advanceTimersByTimeAsync(10); });
    expect(fetchStockData).not.toHaveBeenCalled();
  });
});

it('offers no way out of a replay a page is about, and keeps the rest of the controls', async () => {
  fetchReplayTape.mockImplementation(() => Promise.resolve({ bars: bars(500) }));
  const feed: ReplayFeed = {
    title: 'Run', interval: '1day', currency: 'USD', start: at(400), end: at(420), symbols: ['AAPL', 'MSFT'],
    fills: { time: [], symbol: [], qty: [] }, ledger: { time: [at(400)], equity: [10000] }, open: { since: at(420), asOf: at(420), refresh: 60 },
  };
  const view = mount({ account: 'ws|demo|run', feed, status: 'ready', onExit: null, onSymbol: () => {} }, { current: bars(1000).slice(450) });
  await act(async () => {});
  expect(session().getState()).toMatchObject({ active: true, status: 'ready' });
  const names = Array.from(document.querySelectorAll('button')).map((b) => b.getAttribute('aria-label') ?? b.textContent);
  expect(names.some((n) => /Exit|Start a replay/.test(n ?? ''))).toBe(false);
  expect(document.querySelector('.replay-btn')).toBeNull();
  for (const kept of [/Follow/, /Show future/, /Live/]) expect(names.some((n) => kept.test(n ?? ''))).toBe(true);
  expect(document.querySelector('select')).not.toBeNull();
  act(() => session().exit());
  expect(session().getState().active).toBe(true);
  // Where leaving goes back to the live chart, Exit is there.
  view.rerender({ account: 'ws|demo|run', feed, status: 'ready', onExit: () => {} });
  expect(Array.from(document.querySelectorAll('button')).some((b) => /Exit/.test(b.getAttribute('aria-label') ?? b.textContent ?? ''))).toBe(true);
});
