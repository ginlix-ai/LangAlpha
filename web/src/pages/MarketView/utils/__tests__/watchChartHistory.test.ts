import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { LogicalRange } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { createValueStore } from '@/lib/valueStore';
import { watchChartHistory } from '../watchChartHistory';

const { fetchEarlierBars } = vi.hoisted(() => ({ fetchEarlierBars: vi.fn() }));
vi.mock('@/lib/bars/chartDataLoaders', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/bars/chartDataLoaders')>()), fetchEarlierBars,
}));

const bars = (count: number, from: number): ChartBar[] => Array.from({ length: count }, (_, i) => (
  { time: from + i * 60, open: 1, high: 1, low: 1, close: 1, volume: 1 }
));
const START = 1_700_000_000;
const PAGE = { data: bars(50, START - 50 * 60) };

function watch({ interval = '1min', maPeriod = 0, from = 100 } = {}) {
  const live = { bars: bars(200, START) };
  const replay = { on: false };
  const ma = { period: maPeriod };
  const view = { range: { from, to: from + 50 } as unknown as LogicalRange };
  let moved = (_range: LogicalRange | null) => {};
  const scale = {
    subscribeVisibleLogicalRangeChange: (fn: typeof moved) => { moved = fn; },
    unsubscribeVisibleLogicalRangeChange: () => {},
    getVisibleLogicalRange: () => view.range,
    setVisibleLogicalRange: vi.fn(),
    applyOptions: () => {},
    options: () => ({ fixLeftEdge: true }),
    width: () => 800,
  };
  const history = watchChartHistory({
    symbol: 'AAPL', interval, signal: new AbortController().signal, scale: scale as never, position: createValueStore<number | null>(null),
    bars: () => live.bars, prepend: (merged) => { live.bars = merged; }, maxPeriod: () => ma.period, onStatus: () => {},
    paused: () => replay.on,
  });
  return { history, live, replay, ma, scale, scroll: (range: { from: number; to: number }) => moved(range as unknown as LogicalRange) };
}
const settle = () => vi.advanceTimersByTimeAsync(1000);

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'requestAnimationFrame', 'cancelAnimationFrame'] });
  fetchEarlierBars.mockReset().mockResolvedValue(PAGE);
});
afterEach(() => vi.useRealTimers());

describe('history paging around a replay with bars of its own', () => {
  it('loads the staged backfill once the replay is over, when it was on from the start', async () => {
    const { history, live, replay, scale } = watch();
    replay.on = true;
    await settle();
    expect(fetchEarlierBars).not.toHaveBeenCalled();
    expect(scale.setVisibleLogicalRange).not.toHaveBeenCalled();
    replay.on = false;
    history.resume();
    await settle();
    expect(fetchEarlierBars).toHaveBeenCalledTimes(1);
    expect(live.bars).toHaveLength(250);
    history.resume();
    await settle();
    expect(fetchEarlierBars).toHaveBeenCalledTimes(1);
  });

  it('asks again for a page that landed under the replay, and leaves the replay\'s view alone', async () => {
    let land!: (page: typeof PAGE) => void;
    fetchEarlierBars.mockReturnValueOnce(new Promise((resolve) => { land = resolve; }));
    const { history, live, replay, scale } = watch();
    await settle();
    replay.on = true;
    land(PAGE);
    await settle();
    expect(live.bars).toHaveLength(200);
    expect(scale.setVisibleLogicalRange).not.toHaveBeenCalled();
    replay.on = false;
    history.resume();
    await settle();
    expect(fetchEarlierBars.mock.calls[1].slice(0, 4)).toEqual(fetchEarlierBars.mock.calls[0].slice(0, 4));
    expect(live.bars).toHaveLength(250);
  });

  it('loads what a longer average turned on under the replay needs', async () => {
    const { history, replay, ma } = watch({ interval: '5min' });
    await settle();
    expect(fetchEarlierBars).not.toHaveBeenCalled();
    replay.on = true;
    ma.period = 240;
    history.checkMa();
    await settle();
    expect(fetchEarlierBars).not.toHaveBeenCalled();
    replay.on = false;
    history.resume();
    await settle();
    expect(fetchEarlierBars).toHaveBeenCalledTimes(1);
  });

  it('holds nothing back for a scroll through the replay\'s own bars', async () => {
    const { history, replay, scroll } = watch({ interval: '5min' });
    await settle();
    replay.on = true;
    scroll({ from: 0, to: 50 });
    await settle();
    replay.on = false;
    history.resume();
    await settle();
    expect(fetchEarlierBars).not.toHaveBeenCalled();
  });
});
