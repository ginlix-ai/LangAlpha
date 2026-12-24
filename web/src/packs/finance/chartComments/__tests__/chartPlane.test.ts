import { afterEach, describe, expect, it, vi } from 'vitest';
import type { IChartApi, IPanePrimitive, ISeriesApi, Time } from 'lightweight-charts';
import { chartPlane } from '../chartPlane';

/** A chart with one pane, holding what was attached to it. */
function fakeChart() {
  const attached: IPanePrimitive<Time>[] = [];
  const pane = {
    attachPrimitive: (p: IPanePrimitive<Time>) => attached.push(p),
    detachPrimitive: vi.fn(),
  };
  const chart = {
    subscribeCrosshairMove: vi.fn(),
    unsubscribeCrosshairMove: vi.fn(),
    panes: () => [pane],
  } as unknown as IChartApi;
  return { chart, attached };
}

function planeOn(chart: IChartApi) {
  return chartPlane({
    chart,
    series: {} as ISeriesApi<'Candlestick'>,
    grid: () => ({ bars: [] }) as never,
    identities: () => new Map(),
    interval: () => '1day',
    primitive: () => null,
    seriesKeys: () => new Map(),
  });
}

describe('chartPlane frames', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('runs a repaint frame while the plane is live', () => {
    vi.useFakeTimers();
    const { chart, attached } = fakeChart();
    const plane = planeOn(chart);
    const moved = vi.fn();
    plane.watch(moved);
    attached[0].updateAllViews?.();
    vi.advanceTimersToNextFrame();
    expect(moved).toHaveBeenCalledTimes(1);
  });

  it('drops a frame asked for before the plane was disposed', () => {
    vi.useFakeTimers();
    const { chart, attached } = fakeChart();
    const plane = planeOn(chart);
    const moved = vi.fn();
    // The watch is never stopped: only the plane's own dispose stands between
    // the frame and a chart that is gone.
    plane.watch(moved);
    attached[0].updateAllViews?.();
    plane.dispose();
    vi.advanceTimersToNextFrame();
    expect(moved).not.toHaveBeenCalled();
  });
});
