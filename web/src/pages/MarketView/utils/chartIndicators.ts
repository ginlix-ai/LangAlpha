import type { AreaData, ISeriesApi, LineData, UTCTimestamp } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { createValueStore } from '@/lib/valueStore';
import { calculateMA, calculateRSI, updateRSIIncremental, type RSIState } from './chartHelpers';
import type { PaneLabelPrimitive } from './paneLabelPrimitive';

interface Values {
  prices: Record<number, number>;
  rsiValue: string | null;
}

export function formatAverages(prices: Values['prices'], decimals: number) {
  return Object.fromEntries(Object.entries(prices).map(([period, price]) => [period, price.toFixed(decimals)]));
}

/** One writer for the series, pane caption and toolbar. A forming close
 * always revises the same RSI step until a new candle resets the anchor. */
export class ChartIndicators {
  readonly values = createValueStore<Values>({ prices: {}, rsiValue: null });
  readonly averages = new Map<number, ISeriesApi<'Line'>>();
  rsi?: ISeriesApi<'Area'>;
  label?: PaneLabelPrimitive;
  private anchor?: RSIState;
  private current?: RSIState;

  setData(bars: ChartBar[], periods: number[], period: number | null) {
    const prices: Values['prices'] = {};
    for (const [n, series] of this.averages) {
      const points = periods.includes(n) ? calculateMA(bars, n) : [];
      series.setData(points as LineData[]);
      const last = points.at(-1);
      if (last) prices[n] = last.value;
    }
    const result = period == null ? undefined : calculateRSI(bars, period);
    this.anchor = result?.beforeLast;
    this.current = result?.state ?? undefined;
    this.rsi?.setData((result?.data ?? []) as AreaData[]);
    this.publish(prices, period, result?.data.at(-1)?.value);
  }

  updateHead(bars: ChartBar[], periods: number[], period: number | null, appended: boolean) {
    const head = bars.at(-1)!;
    const time = head.time as UTCTimestamp;
    const prices: Values['prices'] = {};
    for (const n of periods) {
      if (bars.length < n) continue;
      let sum = 0;
      for (let i = bars.length - n; i < bars.length; i++) sum += bars[i].close;
      prices[n] = sum / n;
      this.averages.get(n)?.update({ time, value: prices[n] });
    }
    let value;
    if (period != null && bars.length > period) {
      // The first RSI only has a seed window, no earlier smoothed value.
      if (appended) this.anchor = this.current;
      if (this.anchor) {
        const next = updateRSIIncremental(this.anchor, head.close);
        this.current = next.state;
        value = next.value;
      } else {
        const seed = calculateRSI(bars, period);
        this.current = seed.state ?? undefined;
        value = seed.data.at(-1)?.value;
      }
      if (value != null) this.rsi?.update({ time, value });
    }
    this.publish(prices, period, value);
  }

  private publish(prices: Values['prices'], period: number | null, value?: number) {
    const rsiValue = value?.toFixed(0) ?? null;
    if (period != null) this.label?.setText(`RSI (${period}): ${rsiValue ?? '—'}`);
    this.values.set({ prices, rsiValue });
  }
}
