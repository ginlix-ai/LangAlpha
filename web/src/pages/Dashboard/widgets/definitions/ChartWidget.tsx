import { memo, useCallback, useEffect, useRef, useState, useSyncExternalStore } from 'react';
import { TickerLogo } from '@/components/TickerLogo';
import { useTranslation } from 'react-i18next';
import { ExternalLink, Maximize2, RotateCcw, ZoomIn, ZoomOut } from 'lucide-react';
import { useNavigate } from 'react-router';
import { Loader } from '@/components/ui/loader';
import {
  createChart,
  ColorType,
  CrosshairMode,
  LineStyle,
  LineType,
  type IChartApi,
  type ISeriesApi,
  type MouseEventParams,
  type UTCTimestamp,
  AreaSeries,
  CandlestickSeries,
  HistogramSeries,
  LineSeries,
} from 'lightweight-charts';
import { useSymbolSearch } from '@/hooks/useSymbolSearch';
import { normalizeSymbolInput, readTypedTicker } from '@/lib/marketUtils';
import {
  getChartTheme,
  STAGE2_BACKFILL_DAYS,
  SCROLL_CHUNK_DAYS,
  SCROLL_LOAD_THRESHOLD,
  RANGE_CHANGE_DEBOUNCE_MS,
  EXTENDED_HOURS_INTERVALS,
  TARGET_BAR_SPACING,
  computeExtendedHoursRegions,
  getExtendedHoursType,
} from '@/pages/MarketView/utils/chartConstants';
import { ExtendedHoursBgPrimitive } from '@/pages/MarketView/utils/extendedHoursBg';
import {
  INTERVALS as MARKET_INTERVALS,
  INTERVAL_SECONDS,
  WS_FOLD_INTERVALS,
  isUSEquity,
  fetchStockData,
  computeInitialLoadRange,
  defaultBarsView,
  dedupeMergeByTime,
  rangeBeforeOldest,
  formatMoney,
  quoteCurrency,
  foldMinuteBar,
  chartPriceFormat,
  timezoneForSymbol,
  useCurrencyDisplay,
  useLiveBars,
} from '@/lib/bars';
import { chartSecToDateStr, dateStrInTz } from '@/lib/utils';
import { createValueStore, type ValueStore } from '@/lib/valueStore';
import { useMarketDataWSContext } from '@/pages/MarketView/contexts/MarketDataWSContext';
import { useTheme } from '@/contexts/ThemeContext';
import { createDateFormatter, createFormatter, grouped2, integer } from '@/lib/format';
import { useLocale } from '@/hooks/useLocale';
import type { WidgetRenderProps, WidgetSettingsProps } from '../types';
import { useWidgetContextExport } from '@/lib/chatContext/contextSnapshot';
import {
  serializeOhlcvToMarkdown,
  summarizeOhlcv,
} from '../framework/snapshotSerializers';
import { wrapWidgetContext } from '@/lib/chatContext/wrapWidgetContext';

// Compact volumes ("1.23B", "1.23M", "1.2K"). Intl.NumberFormat with
// notation: 'compact' produces locale-appropriate scale suffixes — `1.23亿`
// instead of `123M` for zh-CN, `1.23 Mio.` for de-DE.
const fmtVolumeCompact = createFormatter({ notation: 'compact', compactDisplay: 'short', maximumFractionDigits: 2 });
// Hover labels use the venue-wall-clock-as-UTC convention shared across the
// chart; timeZone: 'UTC' keeps the formatter from reapplying any regional
// shift while month/day names still respect the user's locale.
const fmtHoverDay = createDateFormatter({ month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' });
const fmtHoverIntraday = createDateFormatter({ month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false, timeZone: 'UTC' });

// Widget intervals mirror MarketView's bar-interval keys (not the old
// visible-range labels). The interval IS the backend interval; we share
// INITIAL_LOAD_DAYS / SCROLL_CHUNK_DAYS / etc. with MarketView so history
// loading behaves identically.
//   • 4hour excluded — not supported on the yfinance tier, and we don't plumb
//     provider-tier gating into the widget today.
type ChartInterval = '1min' | '5min' | '15min' | '30min' | '1hour' | '1day';
type ChartType = 'candle' | 'area' | 'line';

type ChartConfig = {
  symbol: string;
  interval: ChartInterval;
  chartType: ChartType;
};

const EXCLUDED_INTERVALS = new Set<string>(['4hour']);

// Ordered for the toolbar; labels mirror MarketView's INTERVALS table.
const WIDGET_INTERVALS: { key: ChartInterval; label: string }[] = MARKET_INTERVALS
  .filter(({ key }) => !EXCLUDED_INTERVALS.has(key))
  .map(({ key, label }) => ({ key: key as ChartInterval, label }));

const VALID_INTERVALS: ReadonlySet<ChartInterval> = new Set(
  WIDGET_INTERVALS.map((i) => i.key),
);

const DEFAULT_CONFIG: ChartConfig = { symbol: 'NVDA', interval: '1day', chartType: 'candle' };

// Live-tick handling mirrors MarketView: 1min aggregates WS second-ticks into
// its own bucket natively (the bar's `open` is anchored to the true bucket
// start); 5min–1hour fold the same ticks into the REST-seeded forming bucket
// via foldMinuteBar (open stays REST-owned, so mid-bucket observation is
// safe); 1day is poll-only in the widget.
const LIVE_BUCKET_SEC = 60;

type Bar = {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
};

// Hover timestamps are stored as venue-wall-clock-as-UTC (same 'Z' trick the
// rest of the chart uses); the formatters are pinned to timeZone: 'UTC' so the
// read reflects market-local values, while month/day names follow the locale.
function formatHoverTime(timeSec: number, daily: boolean, locale: string): string {
  const d = new Date(timeSec * 1000);
  return daily ? fmtHoverDay(d, locale) : fmtHoverIntraday(d, locale);
}

function formatHoverVolume(v: number, locale: string): string {
  // Round-only for sub-1K values matches the prior `String(Math.round(v))`
  // shape (no decimals on small volumes); compact format kicks in above.
  if (v < 1e3) return integer(v, locale);
  return fmtVolumeCompact(v, locale);
}

type HoverBar =
  | { time: number; open?: number; high?: number; low?: number; close: number; volume?: number }
  | null;

// Subscribes to the hover store so per-mousemove crosshair updates re-render
// only this strip, never the widget that owns the chart.
const HoverReadout = memo(function HoverReadout({
  store,
  daily,
}: {
  store: ValueStore<HoverBar>;
  daily: boolean;
}) {
  const locale = useLocale();
  const hover = useSyncExternalStore(store.subscribe, store.get);
  if (!hover) return null;
  return (
    <div
      className="absolute top-1 left-1 pointer-events-none text-[0.625rem] tabular-nums flex flex-wrap items-center gap-x-2 gap-y-0.5"
      style={{ color: 'var(--color-text-tertiary)' }}
    >
      <span style={{ color: 'var(--color-text-secondary)' }}>
        {formatHoverTime(hover.time, daily, locale)}
      </span>
      {hover.open != null && hover.high != null && hover.low != null && (
        <>
          <span>
            O <span style={{ color: 'var(--color-text-primary)' }}>{grouped2(hover.open, locale)}</span>
          </span>
          <span>
            H <span style={{ color: 'var(--color-text-primary)' }}>{grouped2(hover.high, locale)}</span>
          </span>
          <span>
            L <span style={{ color: 'var(--color-text-primary)' }}>{grouped2(hover.low, locale)}</span>
          </span>
        </>
      )}
      <span>
        C <span style={{ color: 'var(--color-text-primary)' }}>{grouped2(hover.close, locale)}</span>
      </span>
      {hover.volume != null && hover.volume > 0 && (
        <span>
          V <span style={{ color: 'var(--color-text-primary)' }}>{formatHoverVolume(hover.volume, locale)}</span>
        </span>
      )}
    </div>
  );
});

// Return the ET calendar date (YYYY-MM-DD) of a bar. Bar timestamps are stored
// as ET-wall-clock-as-UTC (the 'Z' trick used across the chart), so UTC getters
// read back the ET-local values. Used to group bars by trading day for the
// header's intraday-change summary.
function etDateOfBar(timeSec: number): string {
  const d = new Date(timeSec * 1000);
  const y = d.getUTCFullYear();
  const m = d.getUTCMonth() + 1;
  const dd = d.getUTCDate();
  return `${y}-${String(m).padStart(2, '0')}-${String(dd).padStart(2, '0')}`;
}

function ChartWidget({ instance, updateConfig }: WidgetRenderProps<ChartConfig>) {
  const { t } = useTranslation();
  const locale = useLocale();
  // Merge stored config onto the default, then sanitize the interval: if a
  // persisted dashboard pref has a legacy visible-range key (e.g. '3M') from
  // before the bar-interval refactor, silently fall back to the default so
  // downstream backend calls never see an unrecognized key.
  const merged = { ...DEFAULT_CONFIG, ...instance.config };
  const config: ChartConfig = {
    ...merged,
    interval: VALID_INTERVALS.has(merged.interval as ChartInterval)
      ? (merged.interval as ChartInterval)
      : DEFAULT_CONFIG.interval,
  };
  const navigate = useNavigate();
  const { theme } = useTheme();
  const ct = getChartTheme(theme);
  const ctRef = useRef(ct);
  ctRef.current = ct;

  // Shared WS provided by the Dashboard page. When the market data service is disabled
  // the hook returns an empty `prices` map and `subscribe` is a no-op.
  const { prices, subscribe, unsubscribe, langalphaDataEnabled } = useMarketDataWSContext();

  // --- Refs mirroring MarketChart's data-loading machinery ---
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const seriesRef = useRef<ISeriesApi<'Candlestick'> | ISeriesApi<'Area'> | ISeriesApi<'Line'> | null>(null);
  const volumeRef = useRef<ISeriesApi<'Histogram'> | null>(null);
  const seriesTypeRef = useRef<ChartType>(config.chartType);

  const allDataRef = useRef<Bar[]>([]);
  const oldestDateRef = useRef<number | null>(null); // unix seconds (lightweight-charts time)
  const fetchingRef = useRef(false);
  const rangeChangeTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const extHoursBgRef = useRef<ExtendedHoursBgPrimitive | null>(null);
  // Track which series the primitive is currently attached to so detach on
  // series swap works regardless of series type.
  const extHoursAttachedToRef = useRef<ISeriesApi<'Candlestick' | 'Area' | 'Line'> | null>(null);
  const symbolRef = useRef(config.symbol);
  const intervalRef = useRef<ChartInterval>(config.interval);
  symbolRef.current = config.symbol;
  intervalRef.current = config.interval;

  // --- AbortControllers (one per fetch path) ---
  const initAbortRef = useRef<AbortController | null>(null);
  const stage2AbortRef = useRef<AbortController | null>(null);

  // Snapshot exporter — Tier 1 (text + image). Reads bars from `allDataRef`
  // (the same buffer the chart series draws from) and asks the chart canvas
  // for a JPEG. Same-origin canvas should never taint, but defensive try/
  // catch falls back to text-only if the browser reports it as tainted.
  useWidgetContextExport(instance.id, {
    full: () => {
      const bars = allDataRef.current ?? [];
      const ohlcv = bars.map((b) => ({
        time: new Date(b.time * 1000).toISOString().slice(0, 10),
        open: b.open,
        high: b.high,
        low: b.low,
        close: b.close,
        volume: b.volume,
      }));
      const tableBody = serializeOhlcvToMarkdown(ohlcv);
      const summary = summarizeOhlcv(ohlcv);
      const summaryLine = summary ? `\n<summary>${summary}</summary>` : '';
      const text = wrapWidgetContext(
        'markets.chart',
        {
          symbol: config.symbol,
          interval: config.interval,
          chart_type: config.chartType,
          as_of: new Date().toISOString(),
        },
        tableBody + summaryLine,
      );
      // Try to capture the lightweight-charts canvas as JPEG. If the canvas
      // is tainted (cross-origin texture) or no canvas yet, fall back to
      // directive-only.
      let imageDataUrl: string | undefined;
      try {
        const canvas = containerRef.current?.querySelector('canvas');
        if (canvas instanceof HTMLCanvasElement) {
          imageDataUrl = canvas.toDataURL('image/jpeg', 0.85);
        }
      } catch (err) {
        console.warn('[ChartWidget] canvas capture failed, sending text-only', err);
      }
      const labelBits = [config.symbol.toUpperCase(), config.interval, t('dashboard:widgets.chart.title', { defaultValue: 'Chart' })];
      return {
        widget_type: 'markets.chart',
        widget_id: instance.id,
        label: labelBits.filter(Boolean).join(' · '),
        description: summary || `${ohlcv.length} bars`,
        captured_at: new Date().toISOString(),
        text,
        data: { bars: ohlcv, symbol: config.symbol, interval: config.interval, chartType: config.chartType },
        image_jpeg_data_url: imageDataUrl,
      };
    },
  });

  // --- WS live-tick bookkeeping ---
  const lastLiveTickTimeRef = useRef(0); // wall-clock ms of the most recent applied WS tick
  const gapFillDoneRef = useRef(false);
  const gapFillInProgressRef = useRef(false);
  const gapFillRetryRef = useRef(0);
  // WS prices are keyed by uppercased symbol
  const sym = config.symbol.toUpperCase();
  const liveTick = prices.get(sym) ?? null;

  // Live header price (from the latest applied WS tick or REST poll result).
  const [liveLast, setLiveLast] = useState<number | null>(null);
  // Currency for the price axis + header price — the hook owns the {state +
  // mirrored ref} pair, the symbol-reset, and the protocol-meta upgrade.
  // `priceFormatRef` feeds the chart's price formatter so the axis follows the
  // currency without re-creating the chart.
  const { displayCurrency, priceFormatRef, onCurrencyMeta } = useCurrencyDisplay(config.symbol);
  // `loading` is true during the initial fetch for a (symbol, interval) combo.
  // Used to render the chart-body spinner overlay; cleared once data lands.
  const [loading, setLoading] = useState(true);

  // --- Summary state (header) ---
  const [summary, setSummary] = useState<{ first: number; last: number } | null>(null);
  // --- Hover state: populated from crosshair move, shown as a small overlay
  // in the top-left corner of the chart body (TradingView-style). External
  // store, not useState — the crosshair fires per raw mousemove, and a
  // setState here re-renders the whole widget (which also re-registers the
  // context exporter, notifying every WidgetFrame). Only HoverReadout
  // subscribes.
  const hoverStoreRef = useRef<ValueStore<HoverBar> | null>(null);
  hoverStoreRef.current ??= createValueStore<HoverBar>(null);
  const hoverStore = hoverStoreRef.current;
  // Live last overrides the bar-based summary.last whenever a fresher tick is
  // available — lets the header update between bar closes.
  const headerLast = liveLast ?? summary?.last ?? 0;
  const change = summary ? headerLast - summary.first : 0;
  const pct = summary && summary.first ? (change / summary.first) * 100 : 0;
  const positive = change >= 0;
  const changeColor = positive ? ct.upColor : ct.downColor;

  // --- Push the full ref-held dataset to both price and volume series ---
  // Reads theme via `ctRef.current` (synced each render above) so this callback
  // stays referentially stable across renders. Listing `ct.volumeUp` etc. in
  // the deps would re-memoize on every theme toggle, which would then cascade
  // through `mergePrependedData` → the initial-load effect and abort every
  // in-flight fetch. MV uses the same pattern.
  const updateSeriesData = useCallback((bars: Bar[]) => {
    const series = seriesRef.current;
    if (!series) return;
    const theme = ctRef.current;
    const type = seriesTypeRef.current;

    if (type === 'candle') {
      (series as ISeriesApi<'Candlestick'>).setData(
        bars.map((r) => ({
          time: r.time as UTCTimestamp,
          open: r.open,
          high: r.high,
          low: r.low,
          close: r.close,
        })),
      );
    } else {
      (series as ISeriesApi<'Area'> | ISeriesApi<'Line'>).setData(
        bars.map((r) => ({ time: r.time as UTCTimestamp, value: r.close })),
      );
    }

    if (volumeRef.current) {
      volumeRef.current.setData(
        bars.map((r) => ({
          time: r.time as UTCTimestamp,
          value: r.volume,
          color: r.close >= r.open ? theme.volumeUp : theme.volumeDown,
        })),
      );
      // Freeze the volume scale across all loaded bars so zooming/scrolling
      // doesn't rescale each time (lightweight-charts default is auto-scale
      // per visible range, which crushes normal bars when one outlier is in
      // view). We clamp to the 95th percentile so a single opening-auction
      // spike doesn't dominate either — extreme bars simply clip.
      const vols: number[] = [];
      for (const r of bars) if (r.volume > 0) vols.push(r.volume);
      if (vols.length > 0) {
        vols.sort((a, b) => a - b);
        const p95 = vols[Math.min(vols.length - 1, Math.floor(vols.length * 0.95))];
        const maxValue = p95 * 1.1;
        volumeRef.current.applyOptions({
          autoscaleInfoProvider: () => ({
            priceRange: { minValue: 0, maxValue },
          }),
        });
      }
    }

    // Extended-hours shading: only meaningful for US equities on intraday
    // intervals (same gate MarketView uses). Note: the underlying data
    // provider typically only returns pre/post bars for the *current* trading
    // day — historical days come back RTH-only, so those sessions can't be
    // shaded (there are no logical bars in those windows to anchor a region
    // to). This matches MarketView's behavior.
    if (extHoursBgRef.current) {
      const ivOk = EXTENDED_HOURS_INTERVALS.has(intervalRef.current);
      const usEquity = isUSEquity(symbolRef.current);
      extHoursBgRef.current.setColors({ pre: theme.extBgPre, post: theme.extBgPost });
      if (ivOk && usEquity) {
        extHoursBgRef.current.setRegions(computeExtendedHoursRegions(bars));
      } else {
        extHoursBgRef.current.setRegions([]);
      }
    }

    if (bars.length === 0) {
      setSummary(null);
      return;
    }
    // Header change is always the current-session move: the open of the
    // first bar of the latest trading day, vs. the latest close. This stays
    // consistent across intervals (1min and 1day both show "today's move"),
    // and — critically — doesn't drift into "last N days" territory when
    // scroll-load pulls more history into view.
    const lastBar = bars[bars.length - 1];
    const sessionKey = etDateOfBar(lastBar.time);
    let sessionStartIdx = bars.length - 1;
    for (let i = bars.length - 1; i >= 0; i--) {
      if (etDateOfBar(bars[i].time) === sessionKey) sessionStartIdx = i;
      else break;
    }
    const first = bars[sessionStartIdx].open;
    const last = lastBar.close;
    setSummary({ first, last });
  }, []);

  // --- Default view: mirror MarketView's framing (`defaultBarsView`): the
  // latest bar centered at `TARGET_BAR_SPACING[interval]` pixels per bar with
  // room to the right while the widget is wide, the bars packed with a gutter
  // once it is narrow. Keeps the candlestick ratio and scroll feel consistent
  // between the widget and the full chart page.
  const applyDefaultView = useCallback(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const bars = allDataRef.current;
    const ts = chart.timeScale();
    if (bars.length === 0) {
      ts.scrollToRealTime();
      return;
    }
    const barSpacing = TARGET_BAR_SPACING[intervalRef.current] || 8;
    ts.applyOptions({ barSpacing });
    const chartWidth =
      (chart.options() as { width?: number }).width ||
      containerRef.current?.clientWidth ||
      800;
    ts.setVisibleLogicalRange(
      defaultBarsView({ defaultView: 'centered', chartWidth, barSpacing, dataLen: bars.length }),
    );
  }, []);

  // --- Merge newly-fetched older bars and preserve user's visible window ---
  const mergePrependedData = useCallback((newData: Bar[]) => {
    const { merged, prependedCount } = dedupeMergeByTime(allDataRef.current, newData);
    if (prependedCount === 0 && merged === allDataRef.current) return;
    allDataRef.current = merged;
    oldestDateRef.current = merged[0]?.time ?? null;

    const ts = chartRef.current?.timeScale();
    const saved = ts?.getVisibleLogicalRange();
    updateSeriesData(merged);
    if (ts && saved && prependedCount > 0) {
      ts.setVisibleLogicalRange({
        from: saved.from + prependedCount,
        to: saved.to + prependedCount,
      });
    }
  }, [updateSeriesData]);

  // --- Fetch older bars before current oldest and merge (scroll-load path) ---
  // Mirrors MarketView's `fetchAndPrepend`: no AbortController — staleness is
  // detected via the symbol/interval ref guard after the response lands.
  const fetchAndPrepend = useCallback(async (days: number) => {
    if (!oldestDateRef.current || days <= 0) return;
    const sym = symbolRef.current;
    const iv = intervalRef.current;
    const { fromStr, toStr } = rangeBeforeOldest(oldestDateRef.current, days);
    try {
      const res = await fetchStockData(sym, iv, fromStr, toStr);
      if (symbolRef.current !== sym || intervalRef.current !== iv) return; // stale
      const bars = (res?.data ?? []) as Bar[];
      if (bars.length > 0) mergePrependedData(bars);
    } catch (err) {
      const e = err as { name?: string };
      if (e?.name === 'AbortError' || e?.name === 'CanceledError') return;
      console.warn('[chart-widget] scroll-load fetch failed:', err);
    }
  }, [mergePrependedData]);

  const handleScrollLoadMore = useCallback(async () => {
    if (fetchingRef.current) return;
    fetchingRef.current = true;
    try {
      await fetchAndPrepend(SCROLL_CHUNK_DAYS[intervalRef.current] || 0);
    } finally {
      fetchingRef.current = false;
    }
  }, [fetchAndPrepend]);

  // --- Live forming-bar delta-poll (shared controller) ---
  // The hook owns the watermark + reconcile cursors; the component owns bar
  // storage (allDataRef) and the WS tick clock (lastLiveTickTimeRef, written by
  // the WS fold effect). `seedMeta` seeds the watermark + currency from the
  // initial loader's metadata. See useLiveBars for the reconcile/skip invariants.
  // A series rebuilt server-side re-runs that loader (`historyEpoch`), never a splice.
  const [historyEpoch, setHistoryEpoch] = useState(0);
  const { seedMeta, loadFailed } = useLiveBars(config.symbol, config.interval, {
    enabled: true,
    dataRef: allDataRef,
    lastWsTickRef: lastLiveTickTimeRef,
    onMeta: onCurrencyMeta,
    onRebuilt: () => setHistoryEpoch((n) => n + 1),
    onBars: (merged) => {
      updateSeriesData(merged);
      const latest = merged[merged.length - 1];
      if (latest) setLiveLast(latest.close);
    },
  });

  // ============================================================
  // Effect 1: Create chart once on mount
  // ============================================================
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const chart = createChart(el, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: 'transparent' },
        textColor: ct.text,
        fontSize: 10,
      },
      grid: {
        vertLines: { visible: false },
        horzLines: { color: ct.grid, style: LineStyle.Solid, visible: true },
      },
      crosshair: {
        mode: CrosshairMode.Magnet,
        vertLine: { color: ct.text, width: 1, style: LineStyle.Dashed, labelVisible: false },
        horzLine: { color: ct.text, width: 1, style: LineStyle.Dashed, labelVisible: true },
      },
      rightPriceScale: {
        borderVisible: false,
        scaleMargins: { top: 0.1, bottom: 0.2 },
      },
      timeScale: {
        borderVisible: false,
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 4,
      },
      handleScroll: {
        mouseWheel: true,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: false,
      },
      handleScale: {
        // Drag the time axis to scale horizontally, drag the price axis to
        // scale vertically — TradingView-style.
        axisPressedMouseMove: { time: true, price: true },
        mouseWheel: true,
        pinch: true,
      },
    });
    chartRef.current = chart;

    const volume = chart.addSeries(HistogramSeries, {
      priceFormat: { type: 'volume' },
      priceScaleId: 'volume',
      color: 'rgba(128,128,128,0.3)',
    });
    volume.priceScale().applyOptions({
      scaleMargins: { top: 0.8, bottom: 0 },
    });
    volumeRef.current = volume;

    // Extended-hours background primitive — attached to the price series
    // in Effect 3 whenever a series is created or swapped.
    extHoursBgRef.current = new ExtendedHoursBgPrimitive();

    // Scroll-load subscription (debounced). Only fires once initial data
    // has been loaded + default view applied (oldestDateRef is set then).
    const rangeHandler = (range: { from: number; to: number } | null) => {
      if (!range || !oldestDateRef.current) return;
      if (rangeChangeTimerRef.current) clearTimeout(rangeChangeTimerRef.current);
      rangeChangeTimerRef.current = setTimeout(() => {
        // Scroll-load: merge when near the left edge.
        if (range.from <= SCROLL_LOAD_THRESHOLD) {
          handleScrollLoadMore();
        }
      }, RANGE_CHANGE_DEBOUNCE_MS);
    };
    chart.timeScale().subscribeVisibleLogicalRangeChange(rangeHandler);

    // Crosshair → hover overlay. We read seriesRef.current inside the callback
    // so swapping chart types (candle ↔ area ↔ line) keeps working without
    // re-subscribing.
    const crosshairHandler = (param: MouseEventParams) => {
      const series = seriesRef.current;
      if (!series || param.time == null || !param.point) {
        if (hoverStore.get()) hoverStore.set(null);
        return;
      }
      const bar = param.seriesData.get(series) as
        | { open?: number; high?: number; low?: number; close?: number; value?: number }
        | undefined;
      if (!bar) {
        if (hoverStore.get()) hoverStore.set(null);
        return;
      }
      const volBar = volumeRef.current
        ? (param.seriesData.get(volumeRef.current) as { value?: number } | undefined)
        : undefined;
      const time = param.time as unknown as number;
      if (bar.close != null && bar.open != null) {
        hoverStore.set({
          time,
          open: bar.open,
          high: bar.high,
          low: bar.low,
          close: bar.close,
          volume: volBar?.value,
        });
      } else if (bar.value != null) {
        hoverStore.set({ time, close: bar.value, volume: volBar?.value });
      } else {
        if (hoverStore.get()) hoverStore.set(null);
      }
    };
    chart.subscribeCrosshairMove(crosshairHandler);

    return () => {
      if (rangeChangeTimerRef.current) clearTimeout(rangeChangeTimerRef.current);
      chart.timeScale().unsubscribeVisibleLogicalRangeChange(rangeHandler);
      chart.unsubscribeCrosshairMove(crosshairHandler);
      chart.remove();
      chartRef.current = null;
      seriesRef.current = null;
      volumeRef.current = null;
      extHoursAttachedToRef.current = null;
      extHoursBgRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // ============================================================
  // Effect 2: Apply theme changes without recreating the chart
  // ============================================================
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    chart.applyOptions({
      layout: {
        background: { type: ColorType.Solid, color: 'transparent' },
        textColor: ct.text,
      },
      grid: {
        horzLines: { color: ct.grid, style: LineStyle.Solid, visible: true },
        vertLines: { visible: false },
      },
      crosshair: {
        vertLine: { color: ct.text },
        horzLine: { color: ct.text },
      },
    });
  }, [ct.text, ct.grid]);

  // ============================================================
  // Effect 3: Create / swap the price series on chart-type change
  // ============================================================
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;

    // Currency-aware price axis + native crosshair label, scoped to the price
    // series (the volume histogram keeps its `type: 'volume'` format). The
    // formatter reads the ref so the currency follows `displayCurrency`.
    const priceFmt = chartPriceFormat(priceFormatRef);

    // Already correct type — just reapply colors (positive may have flipped).
    if (seriesRef.current && seriesTypeRef.current === config.chartType) {
      const s = seriesRef.current;
      if (config.chartType === 'candle') {
        (s as ISeriesApi<'Candlestick'>).applyOptions({
          upColor: ct.upColor,
          downColor: ct.downColor,
          borderVisible: false,
          wickUpColor: ct.upColor,
          wickDownColor: ct.downColor,
        });
      } else if (config.chartType === 'area') {
        (s as ISeriesApi<'Area'>).applyOptions({
          lineColor: changeColor,
          topColor: positive ? ct.baselineUpFill1 : ct.baselineDownFill2,
          bottomColor: positive ? ct.baselineUpFill2 : ct.baselineDownFill1,
        });
      } else {
        (s as ISeriesApi<'Line'>).applyOptions({ color: changeColor });
      }
      return;
    }

    if (seriesRef.current) {
      chart.removeSeries(seriesRef.current);
      seriesRef.current = null;
      // removeSeries auto-detaches primitives, but clear our bookkeeping too.
      extHoursAttachedToRef.current = null;
    }

    let next: ISeriesApi<'Candlestick'> | ISeriesApi<'Area'> | ISeriesApi<'Line'>;
    if (config.chartType === 'candle') {
      next = chart.addSeries(CandlestickSeries, {
        upColor: ct.upColor,
        downColor: ct.downColor,
        borderVisible: false,
        wickUpColor: ct.upColor,
        wickDownColor: ct.downColor,
        priceFormat: priceFmt,
      });
    } else if (config.chartType === 'area') {
      next = chart.addSeries(AreaSeries, {
        lineColor: changeColor,
        topColor: positive ? ct.baselineUpFill1 : ct.baselineDownFill2,
        bottomColor: positive ? ct.baselineUpFill2 : ct.baselineDownFill1,
        lineWidth: 2,
        lineType: LineType.Simple,
        priceLineVisible: false,
        priceFormat: priceFmt,
      });
    } else {
      next = chart.addSeries(LineSeries, {
        color: changeColor,
        lineWidth: 2,
        priceLineVisible: false,
        priceFormat: priceFmt,
      });
    }
    seriesRef.current = next;
    seriesTypeRef.current = config.chartType;

    // Attach the extended-hours primitive to the new series so the
    // pre/post-market bands stay rendered after a chart-type swap.
    if (extHoursBgRef.current) {
      (next as ISeriesApi<'Candlestick' | 'Area' | 'Line'>).attachPrimitive(extHoursBgRef.current);
      extHoursAttachedToRef.current = next as ISeriesApi<'Candlestick' | 'Area' | 'Line'>;
    }

    // If we already have data loaded (e.g., user toggled chart type), push it.
    if (allDataRef.current.length > 0) updateSeriesData(allDataRef.current);
    // priceFormatRef is a stable ref (from useCurrencyDisplay) — listed so
    // exhaustive-deps sees the formatter's read; its identity never changes.
  }, [config.chartType, changeColor, positive, ct.upColor, ct.downColor, ct.baselineUpFill1, ct.baselineUpFill2, ct.baselineDownFill1, ct.baselineDownFill2, updateSeriesData, priceFormatRef]);

  // The price step is fixed when applied, and the served decimals land after
  // the series exists (first protocol header, symbol change).
  useEffect(() => {
    seriesRef.current?.applyOptions({ priceFormat: chartPriceFormat(priceFormatRef) });
  }, [displayCurrency.decimals, priceFormatRef]);

  // ============================================================
  // Effect 4: Interval label format + initial data load
  // ============================================================
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;
    const isIntraday = config.interval !== '1day';
    const showSeconds = config.interval === '1min';
    chart.timeScale().applyOptions({ timeVisible: isIntraday, secondsVisible: showSeconds });
  }, [config.interval]);

  // Initial (symbol, interval) fetch — resets data, applies default view, and
  // kicks off a silent Stage-2 backfill for more history.
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;

    const sym = config.symbol;
    const iv = config.interval;

    // Abort any in-flight fetches from a prior (symbol, interval) combo so
    // stale responses can't overwrite fresh data.
    initAbortRef.current?.abort();
    stage2AbortRef.current?.abort();
    const ac = new AbortController();
    initAbortRef.current = ac;

    // Reset refs so scroll-load doesn't trigger off stale oldestDateRef during
    // the fetch window; it also prevents a stale merge of old bars.
    allDataRef.current = [];
    oldestDateRef.current = null;
    fetchingRef.current = false;
    gapFillDoneRef.current = false;
    gapFillInProgressRef.current = false;
    gapFillRetryRef.current = 0;
    lastLiveTickTimeRef.current = 0;
    setLiveLast(null);
    setLoading(true);
    // Clear the currently-drawn series so the user sees a clean loading state
    // rather than stale bars from the previous (symbol, interval) combo.
    updateSeriesData([]);

    // Shared helper: STAGE1_LOAD_DAYS if defined (fast-render path for 1min),
    // else INITIAL_LOAD_DAYS; 0 days → undefined bounds (full history).
    // Venue-anchored so the local/UTC date boundary doesn't drop the session
    // the venue is currently trading.
    const { fromStr, toStr } = computeInitialLoadRange(iv, { tz: timezoneForSymbol(sym) });

    (async () => {
      try {
        const res = await fetchStockData(sym, iv, fromStr, toStr, { signal: ac.signal });
        if (ac.signal.aborted || symbolRef.current !== sym || intervalRef.current !== iv) return;
        const bars = (res?.data ?? []) as Bar[];
        if (bars.length === 0) {
          // No bars, from an error or an empty answer: a reload a rebuild
          // asked for is sent again on the next poll tick.
          loadFailed();
          updateSeriesData([]);
          setLoading(false);
          return;
        }
        allDataRef.current = bars;
        oldestDateRef.current = bars[0].time;
        // Surface loader metadata: seed the delta-poll watermark + currency
        // through the shared controller (watermark) and the currency hook.
        seedMeta(res?.meta);
        updateSeriesData(bars);
        // Apply the default view immediately so the visible range is set
        // before the chart first paints (prevents a flash of "all history"
        // when setVisibleRange is called later than the chart's initial
        // layout). We then re-apply in an rAF *and* a short setTimeout to
        // cover the autoSize race: when the widget container is inside a
        // just-laid-out grid, the first ResizeObserver tick may not have
        // fired yet on the sync call, so we reassert once layout is stable.
        applyDefaultView();
        requestAnimationFrame(() => {
          if (ac.signal.aborted) return;
          if (symbolRef.current !== sym || intervalRef.current !== iv) return;
          applyDefaultView();
          setLoading(false);
        });
        setTimeout(() => {
          if (ac.signal.aborted) return;
          if (symbolRef.current !== sym || intervalRef.current !== iv) return;
          applyDefaultView();
        }, 150);

        // --- Stage 2: silent background backfill of more prior history ---
        const backfillDays = STAGE2_BACKFILL_DAYS[iv] || 0;
        if (backfillDays > 0 && oldestDateRef.current) {
          const stage2Ac = new AbortController();
          stage2AbortRef.current = stage2Ac;
          const capturedSym = sym;
          const capturedIv = iv;
          // Yield to the first paint before starting the background fetch.
          setTimeout(async () => {
            if (stage2Ac.signal.aborted) return;
            if (symbolRef.current !== capturedSym || intervalRef.current !== capturedIv) return;
            if (!oldestDateRef.current) return;
            const { fromStr: bfFrom, toStr: bfTo } = rangeBeforeOldest(
              oldestDateRef.current,
              backfillDays,
            );
            try {
              const backfill = await fetchStockData(
                capturedSym,
                capturedIv,
                bfFrom,
                bfTo,
                { signal: stage2Ac.signal },
              );
              if (stage2Ac.signal.aborted) return;
              if (symbolRef.current !== capturedSym || intervalRef.current !== capturedIv) return;
              const extra = (backfill?.data ?? []) as Bar[];
              if (extra.length > 0) mergePrependedData(extra);
            } catch (err) {
              const e = err as { name?: string };
              if (e?.name === 'AbortError' || e?.name === 'CanceledError') return;
              console.warn('[chart-widget] stage-2 backfill failed:', err);
            }
          }, 50);
        }
      } catch (err) {
        const e = err as { name?: string };
        if (e?.name === 'AbortError' || e?.name === 'CanceledError') return;
        console.warn('[chart-widget] initial fetch failed:', err);
        setLoading(false);
      }
    })();

    return () => {
      ac.abort();
      stage2AbortRef.current?.abort();
    };
  }, [config.symbol, config.interval, historyEpoch, applyDefaultView, updateSeriesData, mergePrependedData, seedMeta, loadFailed]);

  // ============================================================
  // Effect 5: WS subscription — one ref-count per symbol across all
  // ChartWidgets sharing the same MarketDataWSProvider. Subscribe on the
  // intervals that consume ticks (1min natively, 5min–1hour via fold);
  // 1day doesn't, so subscribing there is waste.
  // ============================================================
  useEffect(() => {
    if (!langalphaDataEnabled) return;
    if (config.interval !== '1min' && !WS_FOLD_INTERVALS.has(config.interval)) return;
    const upper = config.symbol.toUpperCase();
    if (!upper) return;
    subscribe([upper]);
    return () => {
      unsubscribe([upper]);
    };
  }, [config.symbol, config.interval, langalphaDataEnabled, subscribe, unsubscribe]);

  // ============================================================
  // Effect 6: WS live-tick apply — 1min aggregates second-ticks into its own
  // bucket natively; 5min–1hour fold them into the REST-seeded forming bucket
  // via foldMinuteBar (open stays REST-owned, so mid-bucket observation can't
  // record a wrong `open`). The ≤60s reconcile poll corrects fold drift.
  // Also handles a REST gap fill if the first WS tick lands > 2 buckets past
  // the last REST bar (1min only; fold intervals heal via the reconcile poll).
  // ============================================================
  useEffect(() => {
    if (!liveTick) return;
    const iv = intervalRef.current;
    const isFold = WS_FOLD_INTERVALS.has(iv);
    if (iv !== '1min' && !isFold) return;
    const series = seriesRef.current;
    const vol = volumeRef.current;
    if (!series || !vol) return;

    const b = liveTick.barData;
    if (!b || b.close == null) return;

    // Track freshness so the REST poll can skip when WS is alive.
    lastLiveTickTimeRef.current = Date.now();
    setLiveLast(liveTick.price);

    const data = allDataRef.current;

    if (isFold) {
      const folded = foldMinuteBar(
        data,
        { time: b.time, open: b.open, high: b.high, low: b.low, close: b.close, volume: b.volume ?? 0 },
        INTERVAL_SECONDS[iv],
      );
      if (folded === data) return; // late/out-of-order tick — no-op
      allDataRef.current = folded;
      if (folded.length !== data.length) {
        // Bucket rollover — full redraw so volume recolors and downstream
        // consumers see the finalized bar; once per bucket (5–60 min).
        updateSeriesData(folded);
        return;
      }
      const head = folded[folded.length - 1];
      const headUp = head.close >= head.open;
      const theme = ctRef.current;
      const headExt = isUSEquity(symbolRef.current) &&
        EXTENDED_HOURS_INTERVALS.has(iv) &&
        getExtendedHoursType(head.time);
      if (seriesTypeRef.current === 'candle') {
        (series as ISeriesApi<'Candlestick'>).update({
          time: head.time as UTCTimestamp,
          open: head.open,
          high: head.high,
          low: head.low,
          close: head.close,
        });
      } else {
        (series as ISeriesApi<'Area'> | ISeriesApi<'Line'>).update({
          time: head.time as UTCTimestamp,
          value: head.close,
        });
      }
      vol.update({
        time: head.time as UTCTimestamp,
        value: head.volume,
        color: headExt
          ? headUp ? theme.extVolumeUp : theme.extVolumeDown
          : headUp ? theme.volumeUp : theme.volumeDown,
      });
      return;
    }

    const bucketTime = Math.floor(b.time / LIVE_BUCKET_SEC) * LIVE_BUCKET_SEC;

    // Gap fill: if the first WS tick lands well past our last REST bar, do a
    // one-shot REST fetch to bridge the gap. Retries up to 3 times.
    if (!gapFillDoneRef.current && !gapFillInProgressRef.current && data.length > 0) {
      const lastDataTime = data[data.length - 1].time;
      const gap = bucketTime - lastDataTime;
      const threshold = LIVE_BUCKET_SEC * 2;
      if (gap > threshold) {
        gapFillRetryRef.current += 1;
        if (gapFillRetryRef.current > 3) {
          gapFillDoneRef.current = true;
        } else {
          gapFillInProgressRef.current = true;
          const sym = symbolRef.current;
          const iv = intervalRef.current;
          // lastDataTime is a chart time (venue wall clock as fake UTC) —
          // decode its date by reading it in UTC. "Today" is the venue's
          // trading date, not UTC's (which straddles midnight late in the day).
          const fromStr = chartSecToDateStr(lastDataTime);
          const toStr = dateStrInTz(new Date(), timezoneForSymbol(sym));
          (async () => {
            try {
              const res = await fetchStockData(sym, iv, fromStr, toStr);
              if (symbolRef.current !== sym || intervalRef.current !== iv) return;
              const fill = (res?.data ?? []) as Bar[];
              if (fill.length > 0) {
                const existing = new Set(allDataRef.current.map((x) => x.time));
                const merged = [...allDataRef.current, ...fill.filter((x) => !existing.has(x.time))]
                  .sort((a, z) => a.time - z.time);
                allDataRef.current = merged;
                updateSeriesData(merged);
                const lastFilled = merged[merged.length - 1]?.time ?? 0;
                if (lastFilled >= bucketTime - threshold) gapFillDoneRef.current = true;
              }
            } catch (err) {
              console.debug('[chart-widget] gap fill failed:', err);
            } finally {
              gapFillInProgressRef.current = false;
            }
          })();
        }
      } else {
        gapFillDoneRef.current = true;
      }
    }

    // Out-of-order guard — lightweight-charts' series.update requires time
    // monotonically non-decreasing.
    if (data.length > 0 && bucketTime < data[data.length - 1].time) return;

    let bar: Bar;
    const last = data[data.length - 1];
    if (last && last.time === bucketTime) {
      // Merge into the currently-drawn bar.
      last.high = Math.max(last.high, b.high);
      last.low = Math.min(last.low, b.low);
      last.close = b.close;
      last.volume += b.volume ?? 0;
      bar = last;
    } else {
      // Start a new bucket.
      bar = {
        time: bucketTime,
        open: b.open,
        high: b.high,
        low: b.low,
        close: b.close,
        volume: b.volume ?? 0,
      };
      data.push(bar);
    }

    const up = bar.close >= bar.open;
    const theme = ctRef.current;
    const ext = isUSEquity(symbolRef.current) &&
      EXTENDED_HOURS_INTERVALS.has(intervalRef.current) &&
      getExtendedHoursType(bar.time);
    if (seriesTypeRef.current === 'candle') {
      (series as ISeriesApi<'Candlestick'>).update({
        time: bar.time as UTCTimestamp,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
      });
    } else {
      (series as ISeriesApi<'Area'> | ISeriesApi<'Line'>).update({
        time: bar.time as UTCTimestamp,
        value: bar.close,
      });
    }
    vol.update({
      time: bar.time as UTCTimestamp,
      value: bar.volume,
      color: ext
        ? up ? theme.extVolumeUp : theme.extVolumeDown
        : up ? theme.volumeUp : theme.volumeDown,
    });
  }, [liveTick, updateSeriesData]);

  // --- Toolbar handlers ---
  const handleZoomIn = useCallback(() => {
    const ts = chartRef.current?.timeScale();
    if (!ts) return;
    const current = ts.options().barSpacing ?? 8;
    ts.applyOptions({ barSpacing: Math.min(current * 1.5, 50) });
  }, []);

  const handleZoomOut = useCallback(() => {
    const ts = chartRef.current?.timeScale();
    if (!ts) return;
    const current = ts.options().barSpacing ?? 8;
    ts.applyOptions({ barSpacing: Math.max(current / 1.5, 1) });
  }, []);

  const handleFitAll = useCallback(() => {
    chartRef.current?.timeScale().fitContent();
  }, []);

  const handleResetView = useCallback(() => {
    applyDefaultView();
  }, [applyDefaultView]);

  const hasData = allDataRef.current.length > 0 || summary !== null;

  // Inline symbol search: click the symbol text to edit in place, with a
  // dropdown of matches. Enter picks the first match (or the raw uppercase
  // query if no matches); Escape or outside-click cancels.
  const [editingSymbol, setEditingSymbol] = useState(false);
  const [symbolDraft, setSymbolDraft] = useState(config.symbol);
  const { hits: searchHits, loading: searchLoading } = useSymbolSearch(symbolDraft, 8, { enabled: editingSymbol });
  const symbolEditorRef = useRef<HTMLDivElement | null>(null);
  const symbolInputRef = useRef<HTMLInputElement | null>(null);

  const selectSymbol = useCallback((sym: string) => {
    const next = normalizeSymbolInput(sym);
    if (next && next !== config.symbol) updateConfig({ symbol: next });
    setEditingSymbol(false);
  }, [config.symbol, updateConfig]);

  const startEditSymbol = useCallback(() => {
    setSymbolDraft(config.symbol);
    setEditingSymbol(true);
    requestAnimationFrame(() => {
      symbolInputRef.current?.focus();
      symbolInputRef.current?.select();
    });
  }, [config.symbol]);

  // Outside-click dismiss for the editor + dropdown.
  useEffect(() => {
    if (!editingSymbol) return;
    const onMouseDown = (e: MouseEvent) => {
      if (symbolEditorRef.current && !symbolEditorRef.current.contains(e.target as Node)) {
        setEditingSymbol(false);
      }
    };
    document.addEventListener('mousedown', onMouseDown);
    return () => document.removeEventListener('mousedown', onMouseDown);
  }, [editingSymbol]);

  return (
    // The widget frame draws the card; the chart fills it.
    <div className="flex flex-col h-full">
      <div className="flex items-center justify-between mb-2">
        <div ref={symbolEditorRef} className="relative text-left min-w-0">
          {editingSymbol ? (
            <input
              ref={symbolInputRef}
              type="text"
              value={symbolDraft}
              onChange={(e) => setSymbolDraft(e.target.value.toUpperCase())}
              onKeyDown={(e) => {
                if (e.key === 'Enter') {
                  // Prefer the top search hit so users can type "nvid" and
                  // land on NVDA. Neither the hit nor the draft is taken while
                  // a search is resting or in flight, the same rule as
                  // SymbolSearch: "goog" + a fast Enter must not open GOOG
                  // while GOOGL is on its way, and the listed hits may still
                  // answer the draft that was typed over.
                  const hit = searchHits[0]?.symbol;
                  const typed = readTypedTicker(symbolDraft);
                  if (hit && !searchLoading) selectSymbol(hit);
                  else if (typed && !searchLoading) selectSymbol(typed);
                } else if (e.key === 'Escape') {
                  setEditingSymbol(false);
                  setSymbolDraft(config.symbol);
                }
              }}
              className="text-sm font-semibold tabular-nums bg-transparent border-b px-0 py-0 w-24"
              style={{
                color: 'var(--color-text-primary)',
                borderColor: 'var(--color-accent-primary)',
              }}
              maxLength={12}
              autoComplete="off"
              spellCheck={false}
              placeholder={t('dashboard:widgets.chart.searchPlaceholder')}
            />
          ) : (
            <div className="flex items-baseline gap-2">
              <TickerLogo symbol={config.symbol} className="self-center" />
              <button
                type="button"
                onClick={startEditSymbol}
                title={t('dashboard:widgets.chart.clickToChange')}
                className="text-sm font-semibold tabular-nums hover:opacity-70 transition-opacity"
                style={{ color: 'var(--color-text-primary)' }}
              >
                {config.symbol}
              </button>
              {headerLast > 0 && (
                <span
                  className="text-sm tabular-nums"
                  style={{ color: 'var(--color-text-primary)' }}
                >
                  {formatMoney(headerLast, quoteCurrency(displayCurrency.code, config.symbol), locale)}
                </span>
              )}
            </div>
          )}
          <div className="text-[0.6875rem] tabular-nums" style={{ color: changeColor }}>
            {positive ? '+' : ''}{grouped2(change, locale)} ({positive ? '+' : ''}{grouped2(pct, locale)}%)
          </div>
          {editingSymbol && symbolDraft.trim() && (
            <div
              className="absolute left-0 top-full mt-1 z-20 min-w-[200px] max-w-[280px] rounded-md shadow-lg overflow-hidden"
              style={{
                backgroundColor: 'var(--color-bg-elevated)',
                border: '1px solid var(--color-border-default)',
              }}
            >
              {searchLoading ? (
                <div
                  className="px-2.5 py-1.5 text-[0.6875rem]"
                  style={{ color: 'var(--color-text-tertiary)' }}
                >
                  {t('dashboard:widgets.chart.searching')}
                </div>
              ) : searchHits.length === 0 ? (
                <div
                  className="px-2.5 py-1.5 text-[0.6875rem]"
                  style={{ color: 'var(--color-text-tertiary)' }}
                >
                  {t('dashboard:widgets.chart.noMatchesEnter', { symbol: symbolDraft.trim().toUpperCase() })}
                </div>
              ) : (
                searchHits.map((hit, i) => (
                  <button
                    key={`${hit.symbol}-${i}`}
                    type="button"
                    onMouseDown={(e) => {
                      // Use onMouseDown so the click fires before the input
                      // blur handler can tear down the dropdown.
                      e.preventDefault();
                      selectSymbol(hit.symbol);
                    }}
                    className="w-full text-left px-2.5 py-1.5 flex items-baseline gap-2 transition-colors"
                    style={{ color: 'var(--color-text-primary)' }}
                    onMouseEnter={(e) => {
                      e.currentTarget.style.backgroundColor = 'var(--color-bg-hover)';
                    }}
                    onMouseLeave={(e) => {
                      e.currentTarget.style.backgroundColor = 'transparent';
                    }}
                  >
                    <TickerLogo symbol={hit.symbol} />
                    <span className="text-xs font-semibold tabular-nums">{hit.symbol}</span>
                    {hit.name && (
                      <span
                        className="text-[0.6875rem] truncate"
                        style={{ color: 'var(--color-text-tertiary)' }}
                      >
                        {hit.name}
                      </span>
                    )}
                  </button>
                ))
              )}
            </div>
          )}
        </div>
        <div className="flex items-center gap-2">
          <div className="flex items-center gap-0.5">
            {WIDGET_INTERVALS.map(({ key, label }) => (
              <button
                key={key}
                type="button"
                onClick={() => updateConfig({ interval: key })}
                className="px-1.5 py-0.5 text-[0.625rem] rounded transition-colors"
                style={{
                  backgroundColor: config.interval === key ? 'var(--color-bg-elevated)' : 'transparent',
                  color: config.interval === key ? 'var(--color-text-primary)' : 'var(--color-text-tertiary)',
                  fontWeight: config.interval === key ? 600 : 400,
                }}
              >
                {label}
              </button>
            ))}
          </div>
          <div
            className="flex items-center gap-0.5 pl-2"
            style={{ borderLeft: '1px solid var(--color-border-muted)' }}
          >
            <ToolbarIconBtn title={t('dashboard:widgets.chart.zoomIn')} onClick={handleZoomIn}>
              <ZoomIn size={12} />
            </ToolbarIconBtn>
            <ToolbarIconBtn title={t('dashboard:widgets.chart.zoomOut')} onClick={handleZoomOut}>
              <ZoomOut size={12} />
            </ToolbarIconBtn>
            <ToolbarIconBtn title={t('dashboard:widgets.chart.fitAll')} onClick={handleFitAll}>
              <Maximize2 size={12} />
            </ToolbarIconBtn>
            <ToolbarIconBtn title={t('dashboard:widgets.chart.resetView')} onClick={handleResetView}>
              <RotateCcw size={12} />
            </ToolbarIconBtn>
            <ToolbarIconBtn
              title={t('dashboard:widgets.chart.openInMarket')}
              onClick={() => navigate(`/market?symbol=${encodeURIComponent(config.symbol)}`)}
            >
              <ExternalLink size={12} />
            </ToolbarIconBtn>
          </div>
        </div>
      </div>
      <div className="flex-1 min-h-0 relative overflow-hidden">
        <div ref={containerRef} className="absolute inset-0 overflow-hidden" />
        <HoverReadout store={hoverStore} daily={config.interval === '1day'} />
        {loading && !hasData && (
          // Initial load — full-body shimmer so empty axes don't flash.
          <div
            className="absolute inset-0 rounded animate-pulse flex items-center justify-center"
            style={{ backgroundColor: 'var(--color-bg-subtle)' }}
          >
            <Loader size={18} className="text-(--color-text-tertiary)" />
          </div>
        )}
        {loading && hasData && (
          // Refetch (symbol/interval swap) — subtle corner spinner only; the
          // chart body is already cleared at fetch-start so there's no stale
          // data to hide behind an overlay.
          <div className="absolute top-2 right-2 pointer-events-none">
            <Loader size={14} className="text-(--color-text-tertiary)" />
          </div>
        )}
      </div>
    </div>
  );
}

function ToolbarIconBtn({
  title,
  onClick,
  children,
}: {
  title: string;
  onClick: () => void;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      title={title}
      aria-label={title}
      onClick={onClick}
      className="w-5 h-5 flex items-center justify-center rounded transition-colors"
      style={{ color: 'var(--color-text-tertiary)' }}
      onMouseEnter={(e) => {
        e.currentTarget.style.color = 'var(--color-text-primary)';
        e.currentTarget.style.backgroundColor = 'var(--color-bg-hover)';
      }}
      onMouseLeave={(e) => {
        e.currentTarget.style.color = 'var(--color-text-tertiary)';
        e.currentTarget.style.backgroundColor = 'transparent';
      }}
    >
      {children}
    </button>
  );
}

export function ChartSettings({ config, onChange, onClose }: WidgetSettingsProps<ChartConfig>) {
  const { t } = useTranslation();
  const [draft, setDraft] = useState<ChartConfig>({ ...DEFAULT_CONFIG, ...config });
  useEffect(() => setDraft({ ...DEFAULT_CONFIG, ...config }), [config]);

  const save = () => {
    onChange(draft);
    onClose();
  };

  const types: { key: ChartType; label: string }[] = [
    { key: 'candle', label: t('dashboard:widgets.chart.chartType_candle') },
    { key: 'area', label: t('dashboard:widgets.chart.chartType_area') },
    { key: 'line', label: t('dashboard:widgets.chart.chartType_line') },
  ];

  return (
    <div className="space-y-3">
      <div>
        <label className="text-xs block mb-1" style={{ color: 'var(--color-text-secondary)' }}>
          {t('dashboard:widgets.chart.settingsSymbol')}
        </label>
        <input
          type="text"
          className="w-full px-2 py-1.5 text-sm rounded border"
          style={{
            backgroundColor: 'var(--color-bg-input)',
            borderColor: 'var(--color-border-default)',
            color: 'var(--color-text-primary)',
          }}
          value={draft.symbol}
          onChange={(e) => setDraft((p) => ({ ...p, symbol: e.target.value.toUpperCase() }))}
          onKeyDown={(e) => e.key === 'Enter' && save()}
        />
      </div>
      <div>
        <label className="text-xs block mb-1" style={{ color: 'var(--color-text-secondary)' }}>
          {t('dashboard:widgets.chart.settingsChartType')}
        </label>
        <div className="flex gap-1">
          {types.map((t) => (
            <button
              key={t.key}
              type="button"
              onClick={() => setDraft((p) => ({ ...p, chartType: t.key }))}
              className="flex-1 px-2 py-1 text-xs rounded border transition-colors"
              style={{
                backgroundColor: draft.chartType === t.key ? 'var(--color-btn-primary-bg)' : 'transparent',
                color: draft.chartType === t.key ? 'var(--color-btn-primary-text)' : 'var(--color-text-secondary)',
                borderColor: 'var(--color-border-default)',
              }}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>
      <div className="flex justify-end gap-2 pt-1">
        <button
          type="button"
          onClick={onClose}
          className="px-3 py-1 text-xs rounded border"
          style={{ color: 'var(--color-text-primary)', borderColor: 'var(--color-border-default)' }}
        >
          {t('dashboard:widgets.common.cancel')}
        </button>
        <button
          type="button"
          onClick={save}
          className="px-3 py-1 text-xs rounded font-medium"
          style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
        >
          {t('dashboard:widgets.common.save')}
        </button>
      </div>
    </div>
  );
}

export default ChartWidget;
