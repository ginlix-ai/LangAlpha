import { useEffect, type RefObject } from 'react';
import type { IChartApi, ISeriesApi, PriceFormatCustom } from 'lightweight-charts';
import { useLocale } from '@/hooks/useLocale';
import { createFormatter } from '@/lib/format';

/**
 * The time axis in the app's language. Left alone, lightweight-charts takes the
 * browser's, and writes the crosshair date day first in every language.
 */
export function chartLocalization(locale: string): { locale: string; dateFormat: string } {
  return { locale, dateFormat: locale.startsWith('zh') ? 'yyyy年MM月dd日' : "dd MMM 'yy" };
}

/** A bar's volume, shortened as the reader counts: `64.84M`, or `6484万` in
 *  Chinese. A coin trades in fractions, so a small one keeps its figures. */
export const formatBarVolume = createFormatter({
  notation: 'compact', maximumFractionDigits: 2, maximumSignificantDigits: 2, roundingPriority: 'morePrecision',
});

/** A volume series' axis. The library's own `volume` format knows only K, M and B. */
export function chartVolumeFormat(locale: string): PriceFormatCustom {
  return { type: 'custom', minMove: 1, formatter: (volume: number) => formatBarVolume(volume, locale) };
}

/** Keeps a chart that outlives a language switch in the app's language. Call it after the effect that creates the chart. */
export function useChartLocalization(
  chartRef: RefObject<IChartApi | null>,
  volumeRef: RefObject<ISeriesApi<'Histogram'> | null>,
): void {
  const locale = useLocale();
  useEffect(() => {
    chartRef.current?.applyOptions({ localization: chartLocalization(locale) });
    volumeRef.current?.applyOptions({ priceFormat: chartVolumeFormat(locale) });
  }, [chartRef, volumeRef, locale]);
}
