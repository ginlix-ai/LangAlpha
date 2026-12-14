import { useEffect, useMemo, useState, type RefObject } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { IChartApi } from 'lightweight-charts';
import {
  DELTA_POLL_CADENCE_MS, fetchStockData, INTERVAL_LABEL, INTERVAL_SECONDS,
  RANGE_CHANGE_DEBOUNCE_MS,
} from '@/lib/bars';
import { barRequestDate } from '@/lib/bars/chartDataLoaders';
import { day } from './paneSeries';
import { chartHistory } from './queryKeys';
import { buildProfiles, MIN_PROFILE_SPACING } from './candleProfiles';
import type { PriceBar, PriceDisplay } from './priceDisplay';

type Window = { symbol: string; interval: string; from: number; to: number; crowded: boolean };

export function useCandleProfiles(chartRef: RefObject<IChartApi | null>, displayRef: RefObject<PriceDisplay | null>,
  bars: readonly PriceBar[], symbol: string, interval: string, enabled: boolean, chartKey: object | null, chartTz?: string) {
  const { t } = useTranslation('marketView', { keyPrefix: 'priceStyle' });
  const [viewport, setViewport] = useState<Window>();
  const [moving, setMoving] = useState(false);
  const fine = interval === '1day' || interval === '4hour' ? '5min' : '1min';
  const hasBars = bars.length > 0;
  const supported = INTERVAL_SECONDS[interval] > INTERVAL_SECONDS[fine];
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart || !enabled || !supported || !hasBars) return;
    const scale = chart.timeScale();
    let timer: ReturnType<typeof setTimeout>;
    const measure = () => {
      clearTimeout(timer);
      setMoving(true);
      timer = setTimeout(() => {
        setMoving(false);
        const range = scale.getVisibleRange();
        if (!range) return;
        const from = Number(range.from), to = Number(range.to);
        const limit = fine === '5min' ? 180 : 21;
        const crowded = scale.options().barSpacing < MIN_PROFILE_SPACING || to - from > limit * 86400;
        setViewport({ symbol, interval, from, to, crowded });
      }, RANGE_CHANGE_DEBOUNCE_MS);
    };
    measure();
    scale.subscribeVisibleLogicalRangeChange(measure);
    return () => {
      clearTimeout(timer);
      scale.unsubscribeVisibleLogicalRangeChange(measure);
    };
  }, [chartRef, enabled, supported, hasBars, symbol, interval, fine, chartKey]);

  const view = enabled && hasBars && supported && viewport?.symbol === symbol && viewport.interval === interval ? viewport : null;
  const visible = useMemo(() => view && !view.crowded
    ? bars.filter(b => b.time >= view.from && b.time <= view.to) : [], [bars, view]);
  // The shared chart axis can end on a different venue's session.
  const date = (bar?: PriceBar) => !bar ? '' : bar.tradeDay != null
    ? day(bar.tradeDay) : barRequestDate(symbol, bar.time, chartTz);
  const from = date(visible[0]);
  const to = date(visible.at(-1));
  const cadence = DELTA_POLL_CADENCE_MS[interval];
  const { data, isPending, isError, isPlaceholderData } = useQuery({
    queryKey: chartHistory.profileBars(symbol, fine, from, to, chartTz),
    enabled: visible.length > 0,
    queryFn: async ({ signal }) => {
      const result = await fetchStockData(symbol, fine, from, to, { signal, chartTz });
      if (result.error || result.meta?.truncated) throw new Error(result.error ?? 'Incomplete intraday history');
      return { symbol, fine, chartTz, bars: result.data };
    },
    // Keep overlapping profiles in place while a pan fetches the next window.
    placeholderData: previous => previous?.symbol === symbol && previous.fine === fine && previous.chartTz === chartTz ? previous : undefined,
    staleTime: cadence, retry: false,
    refetchInterval: view && view.to >= (bars.at(-1)?.time ?? Infinity) ? cadence : false,
  });
  const profiles = useMemo(() => data && visible.length ? buildProfiles(visible, data.bars, interval, symbol) : undefined,
    [data, visible, interval, symbol]);
  useEffect(() => {
    if (enabled) displayRef.current?.setProfiles(profiles);
  }, [enabled, displayRef, profiles, chartKey]);

  if (!enabled) return null;
  const status = !supported ? 'profileInterval' : moving ? 'profileLoading' : view?.crowded ? 'profileZoom'
    : view && !visible.length ? 'profileUnavailable' : !view || isPending || isPlaceholderData ? 'profileLoading' : !profiles?.size ? 'profileUnavailable'
    : profiles.size < visible.length || isError ? 'profilePartial' : 'profileEstimate';
  return { status, label: t(status, { interval: INTERVAL_LABEL[fine] }) };
}
