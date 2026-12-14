import type { ChartBar } from '@/lib/bars/marketProtocol';
import { calculateMA, calculateRSI } from '@/pages/MarketView/utils/chartHelpers';
import { compute, type Pane, type Point, type Study } from './model.mjs';

export const units: Partial<Record<Study, string>> = {
  index: '%', drawdown: '%', volatility: '%', volume: '×', strength: ' pp',
};
// A selection and a viewport store chart coordinates. Only the labels
// and calendar calculations should use the corresponding trading dates.
export function day(time: number, bars?: readonly ChartBar[]) {
  const date = bars?.find(bar => bar.time === time)?.tradeDay ?? time;
  return new Date(date * 1000).toISOString().slice(0, 10);
}
export const isCandlePane = ({ study }: Pane) => study === 'price' || study === 'breakout';

// Keep each native x coordinate. A UTC pair can be plotted on the prior
// evening in New York while sharing a trading date with a US equity.
export const session = (bar: Pick<ChartBar, 'time' | 'tradeDay'>) => bar.tradeDay ?? Math.floor(bar.time / 86400) * 86400;

// Only the two legs of a comparison share a calendar. Warmup rows stay
// on the axis as whitespace so a long lookback never hides another pane.
export function paneSeries(spec: Pane, symbol: string, source: ChartBar[], peer: ChartBar[] | undefined,
  through: number, since: number) {
  const byDate = peer && new Map<number, ChartBar>();
  if (peer && byDate) {
    for (const bar of peer) {
      if (bar.time > through) break;
      byDate.set(session(bar), bar);
    }
  }
  const bars = source.filter(b => b.time <= through && (!byDate || byDate.has(session(b))));
  const first = bars.findIndex(b => b.time >= since);
  const baseline = first < 0 ? bars.length - 1 : first;
  const warmup = Math.min(spec.period ?? 0, bars.length);
  const rows: Point[] = bars.slice(0, warmup).map(bar => ({ value: isCandlePane(spec) ? bar.close : null }));
  if (bars.length > warmup) {
    if (spec.study === 'rsi') {
      rows.push(...calculateRSI(bars, spec.period).data);
    } else {
      const data = { [symbol]: bars };
      if (spec.benchmark && byDate) data[spec.benchmark] = bars.map(b => byDate.get(session(b))!);
      rows.push(...compute(spec, symbol, data, bars.length, bars.length - warmup, baseline));
    }
  }
  const averages = spec.ma?.map(n => calculateMA(bars, n)) ?? [];
  return { bars, rows, averages, baseline: bars[baseline]?.time };
}

// Idle readouts follow the last actual observation inside the window.
export function lastSession(source: ChartBar[], peer: ChartBar[] | undefined, from: number, through: number, cutoff = through) {
  let j = (peer?.length ?? 0) - 1;
  while (peer && j >= 0 && peer[j].time > cutoff) j--;
  for (let i = source.length - 1; i >= 0 && source[i].time >= from; i--) {
    const time = source[i].time;
    if (time > through) continue;
    if (!peer) return time;
    const date = session(source[i]);
    while (j >= 0 && session(peer[j]) > date) j--;
    if (j >= 0 && session(peer[j]) === date) return time;
  }
}

export function paneReading(series: ReturnType<typeof paneSeries>, time: number | null) {
  const index = time == null ? -1 : series.bars.findIndex(b => b.time === time);
  return { index, bar: series.bars[index], row: series.rows[index] };
}

export function paneContext({ draw, ...spec }: Pane, symbol: string, series: ReturnType<typeof paneSeries>,
  from: number, through: number, time: number) {
  if (symbol === spec.benchmark) return { ...spec, error: 'same benchmark' };
  const { bar, row } = paneReading(series, time);
  const window = { ...spec, ...(draw && { drawing: true }), from: day(from, series.bars),
    through: day(through, series.bars), asOf: day(bar?.tradeDay ?? time) };
  if (!row || !bar) return { ...window, error: 'no session on this date' };
  const price = isCandlePane(spec) ? {
    open: bar.open, high: bar.high, low: bar.low, volume: bar.volume,
    averages: spec.ma?.map((_, i) => series.averages[i].find(p => p.time === time)?.value),
  } : undefined;
  return { ...window, value: row.value, price,
    benchmarkValue: row.other, unit: units[spec.study], upper: row.upper, lower: row.lower };
}

export function canUpdateTail(prev: { bars: ChartBar[]; rows: Point[] }, bars: ChartBar[], rows: Point[]) {
  const n = prev.bars.length;
  if (!n || bars.length < n || bars.length > n + 1 || prev.bars[n - 1].time !== bars[n - 1].time) return false;
  for (let i = 0; i < bars.length - 1; i++) {
    const a = prev.rows[i], b = rows[i];
    if (prev.bars[i] !== bars[i] || a.value !== b.value || a.other !== b.other ||
        a.lower !== b.lower || a.upper !== b.upper) return false;
  }
  return true;
}
