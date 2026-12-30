import { beforeEach, expect, it } from 'vitest';
import { PriceScaleMode } from 'lightweight-charts';
import { seedChartSettings } from '../chartSettings';
import { loadPref, loadRsiPref, maPeriodsPref, priceScaleModePref, priceStylePref } from '../prefs';

beforeEach(() => localStorage.clear());

it("stores a reader's settings where the chart reads them", () => {
  seedChartSettings({ ma: [], rsi: null, candle: 'hollow', volume: [], scale: 'percent' });
  expect(loadRsiPref()).toEqual({ period: 14, shown: false });
  expect(loadPref('maPeriods', maPeriodsPref, [20])).toEqual([]);
  expect(loadPref('priceStyle', priceStylePref, { candle: 'standard', volumeOverlays: ['session'] })).toEqual({ candle: 'hollow', volumeOverlays: [] });
  expect(loadPref('priceScaleMode', priceScaleModePref, PriceScaleMode.Normal)).toBe(PriceScaleMode.Percentage);

  seedChartSettings({ ma: [100], rsi: 21, candle: 'standard', volume: ['session'], scale: 'normal' });
  expect(loadRsiPref()).toEqual({ period: 21, shown: true });
});
