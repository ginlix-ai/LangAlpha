import { CandlestickSeries, HistogramSeries, type IChartApi } from 'lightweight-charts';
import type { chartPriceFormat } from '@/lib/bars';
import { candleStyle, type ChartThemeColors } from '@/pages/MarketView/utils/chartConstants';
import { PriceDisplay } from './priceDisplay';

// Both hosts need the raw OHLC scale even when a primitive paints the candles.
export function createPricePane(chart: IChartApi, colors: ChartThemeColors, options: {
  priceFormat?: ReturnType<typeof chartPriceFormat>;
  volumeTop: number;
  showVolumeLabel: boolean;
}) {
  const { priceFormat, volumeTop, showVolumeLabel } = options;
  const price = chart.addSeries(CandlestickSeries, { ...candleStyle(colors), ...(priceFormat && { priceFormat }) });
  const display = new PriceDisplay();
  price.attachPrimitive(display);
  const volume = chart.addSeries(HistogramSeries, {
    priceFormat: { type: 'volume' }, priceScaleId: 'volume',
    priceLineVisible: showVolumeLabel, lastValueVisible: showVolumeLabel,
  });
  chart.priceScale('volume').applyOptions({ scaleMargins: { top: volumeTop, bottom: 0 } });
  return { price, display, volume };
}
