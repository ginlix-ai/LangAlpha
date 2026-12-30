import { renderHook } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import type { ChartLayer, StoredChartLayer } from '../../types/chartLayer';
import { layerTimeToSeconds } from '../../utils/chartLayer/timeGrid';
import { chartKeyFor } from '@/lib/bars/chartId';
import { useChartLayerDrawing, type ChartLayerDrawingArgs } from '../useChartLayerIntegration';

const mocks = vi.hoisted(() => ({
  rows: [] as StoredChartLayer[],
  hidden: new Set<string>(),
  drawn: [] as unknown[],
}));

vi.mock('../useChartLayerQuery', () => ({ useChartLayerRows: () => mocks.rows }));
vi.mock('../../stores/layerViewStore', () => ({ useHiddenLayers: () => mocks.hidden }));
vi.mock('../useChartLayers', () => ({
  useChartLayers: (args: { layers: unknown }) => {
    mocks.drawn.push(args.layers);
    return { markers: [] };
  },
}));

const layer: ChartLayer = {
  version: 1,
  id: 'l1',
  title: 'Trend',
  symbol: 'NVDA',
  timeframe: '1day',
  source: { kind: 'python' },
  panes: [],
  series: [{ id: 's', title: 'SMA', pane: 'price', type: 'line', data: [
    { time: '2024-01-02', value: 1 }, { time: '2024-01-03', value: 2 }, { time: '2024-01-04', value: 3 },
  ] }],
  fills: [],
  levels: [],
  markers: [],
  regimes: [],
  drawings: [],
  alerts: [],
};
const row: StoredChartLayer = { workspace_id: 'w', chart_id: 'NVDA:1day', symbol: 'NVDA', timeframe: '1day', layer_id: 'l1', layer };
const at = (t: string) => layerTimeToSeconds(t)!;

const args = (clip: number | null): ChartLayerDrawingArgs => ({
  chartRef: { current: null },
  seriesRef: { current: null },
  chartData: [],
  chartKey: chartKeyFor('ws-1', 'NVDA', '1day'),
  interval: '1day',
  theme: 'light',
  enabled: true,
  builtins: {} as ChartLayerDrawingArgs['builtins'],
  clip,
});

const lastDrawn = () => mocks.drawn.at(-1) as StoredChartLayer[];

describe('useChartLayerDrawing against a bar replay', () => {
  beforeEach(() => {
    mocks.rows = [row];
    mocks.hidden = new Set();
    mocks.drawn = [];
  });

  it('draws nothing for cached layers while the feed is deferred (no bars yet)', () => {
    const { result } = renderHook(() => useChartLayerDrawing(args(-Infinity)));
    expect(result.current.visible).toEqual([]);
    expect(lastDrawn()).toEqual([]);
  });

  it('draws nothing after an interval switch empties the bars', () => {
    const { result, rerender } = renderHook(({ clip }) => useChartLayerDrawing(args(clip)), {
      initialProps: { clip: at('2024-01-03') },
    });
    expect(result.current.visible[0].layer.series[0].data).toHaveLength(2);
    rerender({ clip: -Infinity });
    expect(result.current.visible).toEqual([]);
    expect(lastDrawn()).toEqual([]);
  });

  it('draws nothing after a failed load', () => {
    const { result, rerender } = renderHook(() => useChartLayerDrawing(args(-Infinity)));
    const first = result.current.visible;
    rerender();
    expect(result.current.visible).toBe(first);
    expect(first).toEqual([]);
  });

  it('draws the clipped layers once bars arrive', () => {
    const { result, rerender } = renderHook(({ clip }) => useChartLayerDrawing(args(clip)), {
      initialProps: { clip: -Infinity },
    });
    rerender({ clip: at('2024-01-03') });
    expect(result.current.visible).toHaveLength(1);
    expect(result.current.visible[0].layer.series[0].data.map((d) => d.time)).toEqual(['2024-01-02', '2024-01-03']);
    expect(lastDrawn()).toBe(result.current.visible);
  });

  it('draws the layers unclipped with no replay', () => {
    const { result } = renderHook(() => useChartLayerDrawing(args(null)));
    expect(result.current.visible).toEqual([row]);
    expect(result.current.visible[0]).toBe(row);
  });
});
