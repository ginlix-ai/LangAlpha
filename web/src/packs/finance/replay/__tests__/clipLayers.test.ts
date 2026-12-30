// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { ChartLayer, StoredChartLayer } from '@/pages/MarketView/types/chartLayer';
import { clipLayer, clipLayers } from '../clipLayers';
import { layerTimeToSeconds } from '@/pages/MarketView/utils/chartLayer/timeGrid';

const layer: ChartLayer = {
  version: 1,
  id: 'l1',
  title: 'Trend',
  symbol: 'AAPL',
  timeframe: '1day',
  source: { kind: 'python' },
  panes: [],
  series: [{ id: 's', title: 'SMA', pane: 'price', type: 'line', data: [
    { time: '2024-01-02', value: 1 }, { time: '2024-01-03', value: 2 }, { time: '2024-01-04', value: 3 },
  ] }],
  fills: [],
  levels: [{ price: 100, pane: 'price', title: 'Support' }],
  markers: [
    { time: '2024-01-02', position: 'aboveBar', shape: 'circle' },
    { time: '2024-01-05', position: 'aboveBar', shape: 'circle' },
  ],
  regimes: [
    { from: '2024-01-01', to: '2024-01-10', color: '#000' },
    { from: '2024-01-06', to: '2024-01-08', color: '#000' },
  ],
  drawings: [
    { type: 'segment', p1: { time: '2024-01-02', price: 1 }, p2: { time: '2024-01-03', price: 2 } },
    { type: 'segment', p1: { time: '2024-01-02', price: 1 }, p2: { time: '2024-01-09', price: 2 } },
  ],
  alerts: [],
};

const clip = layerTimeToSeconds('2024-01-03')!;

describe('layers at a replay\'s playhead', () => {
  it('holds an analog back until the whole stretch it copies has passed', () => {
    const analog = (source_end: string) => ({
      ...layer,
      drawings: [{
        type: 'analog', source_start: '2024-01-01', source_end, origin: { time: '2024-01-03', price: 1 },
        bars: [{ time: '2024-01-03', open: 1, high: 1, low: 1, close: 1 }],
      }],
    }) as ChartLayer;
    expect(clipLayer(analog('2024-01-02'), clip).drawings).toHaveLength(1);
    expect(clipLayer(analog('2024-01-05'), clip).drawings).toHaveLength(0);
  });

  it('keeps what the playhead has reached and cuts the rest', () => {
    const clipped = clipLayer(layer, clip);
    expect(clipped.series[0].data.map((d) => d.time)).toEqual(['2024-01-02', '2024-01-03']);
    expect(clipped.markers.map((m) => m.time)).toEqual(['2024-01-02']);
    // A regime under way ends at the playhead; one not yet begun is gone.
    expect(clipped.regimes).toHaveLength(1);
    expect(layerTimeToSeconds(clipped.regimes[0].to)).toBe(clip);
    // A drawing shows once all of its points have passed.
    expect(clipped.drawings).toHaveLength(1);
    expect(clipped.levels).toEqual(layer.levels);
  });

  it('clips every row and leaves the stored rows alone', () => {
    const row: StoredChartLayer = { workspace_id: 'w', chart_id: 'AAPL:1day', symbol: 'AAPL', timeframe: '1day', layer_id: 'l1', layer };
    const [out] = clipLayers([row], clip);
    expect(out.layer.markers).toHaveLength(1);
    expect(row.layer.markers).toHaveLength(2);
  });

  it('shows nothing time-bearing and does not throw for a non-finite playhead', () => {
    for (const bad of [-Infinity, NaN, Infinity]) {
      const out = clipLayer(layer, bad);
      expect(out.series[0].data).toEqual([]);
      expect(out.markers).toEqual([]);
      expect(out.regimes).toEqual([]);
      expect(out.drawings).toEqual([]);
      expect(out.levels).toEqual(layer.levels);
    }
    const row: StoredChartLayer = { workspace_id: 'w', chart_id: 'AAPL:1day', symbol: 'AAPL', timeframe: '1day', layer_id: 'l1', layer };
    expect(() => clipLayers([row], -Infinity)).not.toThrow();
  });

  describe('identity', () => {
    const at = (t: string) => layerTimeToSeconds(t)!;
    const row: StoredChartLayer = { workspace_id: 'w', chart_id: 'AAPL:1day', symbol: 'AAPL', timeframe: '1day', layer_id: 'l1', layer: { ...layer, regimes: [] } };

    it('returns the same layer and rows between the same two bars', () => {
      const rows = [row];
      const a = clipLayers(rows, at('2024-01-03'));
      expect(clipLayers(rows, at('2024-01-03') + 3600)).toBe(a);
      expect(clipLayer(row.layer, at('2024-01-03') + 7200)).toBe(a[0].layer);
    });

    it('changes when a point, a marker or a drawing crosses', () => {
      const rows = [row];
      const base = clipLayers(rows, at('2024-01-02'));
      const point = clipLayers(rows, at('2024-01-03'));
      expect(point).not.toBe(base);
      expect(point[0].layer.series[0].data).toHaveLength(2);
      const marker = clipLayers(rows, at('2024-01-05'));
      expect(marker[0].layer.markers).toHaveLength(2);
      const drawing = clipLayers(rows, at('2024-01-09'));
      expect(drawing[0].layer.drawings).toHaveLength(2);
      expect(drawing).not.toBe(marker);
    });

    it('moves an open regime\'s end with the clip', () => {
      const open: ChartLayer = { ...layer, regimes: [{ from: '2024-01-01', to: '2024-01-10', color: '#000' }] };
      const a = clipLayer(open, at('2024-01-03'));
      const b = clipLayer(open, at('2024-01-04'));
      expect(b).not.toBe(a);
      expect(layerTimeToSeconds(b.regimes[0].to)).toBe(at('2024-01-04'));
      expect(clipLayer(open, at('2024-01-04'))).toBe(b);
      // Once the regime has ended on its own it is kept as written.
      const done = clipLayer(open, at('2024-01-11'));
      expect(done.regimes[0].to).toBe('2024-01-10');
    });
  });

  it('keeps the original order of unsorted markers', () => {
    const unsorted: ChartLayer = {
      ...layer,
      markers: [
        { time: '2024-01-04', position: 'aboveBar', shape: 'circle' },
        { time: '2024-01-02', position: 'aboveBar', shape: 'circle' },
        { time: '2024-01-09', position: 'aboveBar', shape: 'circle' },
        { time: '2024-01-03', position: 'aboveBar', shape: 'circle' },
      ],
    };
    const out = clipLayer(unsorted, layerTimeToSeconds('2024-01-04')!);
    expect(out.markers.map((m) => m.time)).toEqual(['2024-01-04', '2024-01-02', '2024-01-03']);
  });
});
