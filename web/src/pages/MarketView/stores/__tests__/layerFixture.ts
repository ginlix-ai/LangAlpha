import type { ChartLayer, ChartLayerArtifactPayload, StoredChartLayer } from '../../types/chartLayer';

const DAY = 86400;
const isWeekday = (secs: number) => ![0, 6].includes(new Date(secs * 1000).getUTCDay());

/** `count` weekday daily bars ending on `last` (chart seconds, UTC midnight). */
export function weekdayBarsTo(count: number, last = Date.UTC(2026, 9, 30) / 1000): number[] {
  const out: number[] = [];
  for (let t = last; out.length < count; t -= DAY) if (isWeekday(t)) out.unshift(t);
  return out;
}

/** `count` weekday daily bars from the date `start` on. */
export function weekdayBarsFrom(start: string, count: number): number[] {
  const out: number[] = [];
  for (let t = Date.parse(start) / 1000; out.length < count; t += DAY) if (isWeekday(t)) out.push(t);
  return out;
}

/** A minimal valid layer; `over` replaces any field. */
export function makeLayer(over: Partial<ChartLayer> = {}): ChartLayer {
  return {
    version: 1,
    id: 'nvda-channel',
    title: 'NVDA rising channel',
    summary: 'Price rides the lower rail of a rising channel; a close under it voids the setup.',
    symbol: 'NVDA',
    timeframe: '1day',
    as_of: '2026-10-28',
    source: { kind: 'python' },
    panes: [],
    series: [
      {
        id: 'ema', title: 'EMA 20', pane: 'price', type: 'line', color: '#e9954a',
        data: [{ time: '2026-10-27', value: 201 }, { time: '2026-10-28', value: 203 }],
      },
    ],
    fills: [],
    levels: [{ price: 195, pane: 'price', title: 'Support' }],
    markers: [],
    regimes: [],
    drawings: [],
    alerts: [],
    ...over,
  };
}

export function makeStored(over: Partial<ChartLayer> = {}, ws = 'ws-1'): StoredChartLayer {
  const layer = makeLayer(over);
  return {
    workspace_id: ws,
    layer_id: layer.id,
    symbol: layer.symbol,
    timeframe: layer.timeframe,
    chart_id: `${layer.symbol}:${layer.timeframe}`,
    layer,
  };
}

export function addPayload(ws: string, over: Partial<ChartLayer> = {}): Extract<ChartLayerArtifactPayload, { op: 'add' }> {
  return { op: 'add', ...makeStored(over, ws) };
}
