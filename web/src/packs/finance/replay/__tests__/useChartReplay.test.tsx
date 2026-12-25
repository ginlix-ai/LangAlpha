import React from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { act, fireEvent, render } from '@testing-library/react';
import type { IChartApi } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { ChartReplayViewContext, useChartReplayView } from '../chartReplayView';
import { useChartReplay, type ChartReplay } from '../useChartReplay';
import type { ReplaySession } from '../ReplaySession';

const DAY = 86400;
const D0 = Date.UTC(2020, 0, 1) / 1000;
const bars = (count: number): ChartBar[] => Array.from({ length: count }, (_, i) => {
  const close = 100 + (i % 50);
  return { time: D0 + i * DAY, open: close, high: close + 1, low: close - 1, close, volume: 1000 };
});

const chartRef = { current: null as IChartApi | null };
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

// Stands in for MarketChart: calls the hook as it does, wires the session and
// provides the view to a legend.
function Chart({ liveTape, interval = '1day', hostActive, futureToggle, onReplay = keep }: {
  liveTape: { current: ChartBar[] }; interval?: string; hostActive?: boolean; futureToggle?: boolean; onReplay?: (replay: ChartReplay) => void;
}) {
  renders.chart();
  const replay = useChartReplay({
    symbol: 'AAPL', interval, theme: 'dark', chartRef, containerRef, liveTape, enabled: true, hostActive, futureToggle,
  });
  React.useLayoutEffect(() => replay.session.connect(HOST), [replay.session]);
  React.useLayoutEffect(() => onReplay(replay));
  return (
    <ChartReplayViewContext.Provider value={replay.view}>
      <Legend />
      {replay.button}
      {replay.transport}
    </ChartReplayViewContext.Provider>
  );
}

function mount(liveTape: { current: ChartBar[] }) {
  render(<Chart liveTape={liveTape} />);
}

beforeEach(() => {
  renders.chart.mockClear();
  renders.legend.mockClear();
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
});
afterEach(() => vi.useRealTimers());

describe('the chart under playback', () => {
  it('re-renders the legend every bar and the chart not at all over 100 frames', () => {
    mount({ current: bars(1000) });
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
    mount({ current: bars(1000) });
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
    render(<Chart liveTape={{ current: tape }} interval={interval} />);
    act(() => session().startPlain());
    act(() => session().stepBy(1 - session().getState().idx));
    expect(made.replay!.view.get()?.at).toBe(at);
  });
});

describe('the button that starts a replay', () => {
  it('lets go of the focus a click gives it, so Space plays rather than exits', () => {
    const view = render(<Chart liveTape={{ current: bars(300) }} />);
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
    const view = render(<Chart liveTape={liveTape} futureToggle />);
    act(() => session().startPlain());
    act(() => session().setShowFuture(true));
    expect(made.replay!.view.get()?.showFuture).toBe(true);

    view.rerender(<Chart liveTape={liveTape} futureToggle={false} />);
    expect(session().getState().showFuture).toBe(false);
    expect(made.replay!.view.get()?.showFuture).toBe(false);
    expect(view.queryByRole('checkbox')).toBeNull();

    // Back on candles, the toggle is offered again, off until asked for.
    view.rerender(<Chart liveTape={liveTape} futureToggle />);
    expect(session().getState().showFuture).toBe(false);
    expect(view.getByRole('checkbox')).not.toBeChecked();
  });
});

describe('a chart kept mounted out of sight', () => {
  // Two thread views, each with a chart in replay; only one is on screen.
  function views(active: 'a' | 'b') {
    const a = { replay: null as ChartReplay | null };
    const b = { replay: null as ChartReplay | null };
    const ui = (front: 'a' | 'b') => (
      <>
        <Chart liveTape={{ current: bars(300) }} hostActive={front === 'a'} onReplay={(r) => { a.replay = r; }} />
        <Chart liveTape={{ current: bars(300) }} hostActive={front === 'b'} onReplay={(r) => { b.replay = r; }} />
      </>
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
