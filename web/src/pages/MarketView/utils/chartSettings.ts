import { PriceScaleMode } from 'lightweight-charts';
import type { ChartSettings } from '../types/chartView';
import { savePref, type RsiPref } from './prefs';

export const SCALE_NAMES: Partial<Record<number, ChartSettings['scale']>> = {
  [PriceScaleMode.Normal]: 'normal',
  [PriceScaleMode.Logarithmic]: 'log',
  [PriceScaleMode.Percentage]: 'percent',
};

/** Store a reader's settings where the chart reads them, for the snapshot page to call before it mounts one. */
export function seedChartSettings({ ma, rsi, candle, volume, scale }: ChartSettings): void {
  savePref('maPeriods', ma);
  savePref('rsi', { period: rsi ?? 14, shown: rsi != null } satisfies RsiPref);
  savePref('priceStyle', { candle, volumeOverlays: volume });
  savePref('priceScaleMode', Number(Object.keys(SCALE_NAMES).find((mode) => SCALE_NAMES[Number(mode)] === scale) ?? PriceScaleMode.Normal));
}
