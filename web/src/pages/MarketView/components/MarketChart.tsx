import { useCandleProfiles } from '@/packs/finance/marketLayouts/useCandleProfiles';
import { PROFILE_SPACING } from '@/packs/finance/marketLayouts/candleProfiles';
import React, { useEffect, useMemo, useRef, useState, useImperativeHandle, useCallback, useLayoutEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { createChart, createTextWatermark, ColorType, CrosshairMode, PriceScaleMode, LineType, LineStyle, AreaSeries, BaselineSeries, LineSeries } from 'lightweight-charts';
import { createPricePane } from '@/packs/finance/marketLayouts/pricePane';
import { type PriceDisplay, pricePaint } from '@/packs/finance/marketLayouts/priceDisplay';
import { PriceStylePicker } from '@/packs/finance/marketLayouts/PriceStylePicker';
import * as z from 'zod/mini';
import { candleTypes, volumeTypes, type PriceStyle } from '@/packs/finance/marketLayouts/model.mjs';
import { removeChartAfterCleanups } from '@/packs/finance/chartTeardown';
import type { AreaData, IChartApi, ISeriesApi, ITextWatermarkPluginApi, LogicalRange, MouseEventParams, Time, UTCTimestamp } from 'lightweight-charts';
import html2canvas from 'html2canvas';
import './MarketChart.css';
import { fetchStockData } from '../utils/api';
import {
  defaultBarsView,
  type DefaultBarsView,
  computeInitialLoadRange,
  dedupeMergeByTime,
  rangeBeforeOldest,
} from '../utils/chartDataLoaders';
import { dailyCandle, dailySource, type DailySource } from '@/lib/bars/dailyCandle';
import { chartPriceFormat, deriveMarketSession, foldMinuteBar, useCurrencyDisplay, useLiveBars, symbolTradeDate, symbolTradeDateOfChartSec } from '@/lib/bars';
import { isIndexFamilySpelling, timezoneForSymbol } from '@/lib/bars/exchanges';
import { RANGE_PRESETS, rangeStartChartSec } from '@/lib/bars/rangePresets';
import type { RangePreset } from '@/lib/bars/rangePresets';
import { cn } from '@/lib/utils';
import VenueClock from './VenueClock';
import { useQuote } from '@/lib/quotes';
import { calculateMA, calculateRSI, updateRSIIncremental } from '../utils/chartHelpers';
import type { RSIState, OHLCDataPoint } from '../utils/chartHelpers';
import {
  getChartTheme,
  useChartTheme,
  INTERVALS, PRIMARY_INTERVAL_KEYS, SCROLL_CHUNK_DAYS,
  SCROLL_LOAD_THRESHOLD, RANGE_CHANGE_DEBOUNCE_MS,
  STAGE2_BACKFILL_DAYS,
  MA_CONFIGS, DEFAULT_ENABLED_MA, RSI_PERIODS, BARS_PER_DAY, TARGET_BAR_SPACING,
  INTERVAL_SECONDS, WS_FOLD_INTERVALS,
  OVERLAY_COLORS, OVERLAY_LABELS,
  EXTENDED_HOURS_INTERVALS, getExtendedHoursType, computeExtendedHoursRegions,
  CLOSE_LINE_COLOR, extBgColors,
  isUSEquity,
} from '../utils/chartConstants';
import type { ChartDataPoint as ChartConstDataPoint } from '../utils/chartConstants';
import { ExtendedHoursBgPrimitive } from '../utils/extendedHoursBg';
import { PRICE_LINE_RESET, sessionPresentation } from '../utils/sessionPresentation';
import { PaneLabelPrimitive } from '../utils/paneLabelPrimitive';
import { selectToolbarTier, type ToolbarTier } from '../utils/toolbarTiers';
import { useTheme } from '@/contexts/ThemeContext';
import { Loader } from '@/components/ui/loader';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { CrosshairTooltipLayer, type CrosshairTooltipState } from './CrosshairTooltip';
import { createValueStore, type ValueStore } from '@/lib/valueStore';
import TradingViewWidget from './TradingViewWidget';
import { TradingViewAttribution } from '@/pages/Dashboard/widgets/framework/TradingViewAttribution';
import { useChartAnnotations } from '../hooks/useChartAnnotations';
import { useChartOverlays } from '../hooks/useChartOverlays';
import { useChartLayerDrawing, useChartLayerIntegration } from '../hooks/useChartLayerIntegration';
import type { ChartView } from '../types/chartView';
import type { LayerFrameReporter } from '../utils/chartLayer/layerReport';
import { chartIdFor, chartKeyFor } from '@/lib/bars/chartId';
import type { ChartCommentsHost } from '@/packs/finance/chartComments/ChartComments';
import { useChartComments } from '../hooks/useChartComments';
import { Eye, EyeOff, SlidersHorizontal, Settings2, Maximize2, Minimize2, ChevronDown, Plus, Minus, RotateCcw, Menu } from 'lucide-react';

import { loadPref, savePref } from '../utils/prefs';
import type { Freshness, SnapshotData } from '@/types/market';
import type { BarData } from '../hooks/useMarketDataWS';
import { useOnClickOutside } from '@/hooks/useOnClickOutside';
import type { ChartBar as ChartDataBar } from '@/lib/bars/marketProtocol';
import { useIsMobile } from '@/hooks/useIsMobile';

type ToolbarMenu = 'intervals' | 'indicators' | 'tools' | 'view';

interface OverlayVisibility {
  earnings: boolean;
  grades: boolean;
  priceTargets: boolean;
  [key: string]: boolean;
}

interface MarketChartProps {
  symbol: string;
  interval?: string;
  /** Active workspace — scopes which agent-drawn chart instance is shown. */
  workspaceId?: string | null;
  onIntervalChange?: (interval: string) => void;
  onCapture?: () => void;
  onStockMeta?: (meta: unknown) => void;
  /** Venue market phase (`pre|open|post|closed`) from the bars responses; null until known. */
  onMarketPhase?: (phase: string | null) => void;
  /** Measured freshness of the chart's own bars — which provider filled them
   *  and how far behind they are. Travels with `onMarketPhase`; null until known. */
  onChartFreshness?: (freshness: Freshness | null) => void;
  quoteData: Record<string, unknown> | null;
  earningsData: unknown;
  overlayData: Record<string, unknown> | null;
  stockMeta: Record<string, unknown> | null;
  liveTick: BarData | null;
  wsStatus: string;
  marketStatus?: Record<string, unknown> | null;
  snapshot: SnapshotData | null;
  /**
   * The owner's comments on the chart, kept with the host's other comment
   * targets and sent from its composer: the Comment tool and the layer it
   * turns on. Left out where nothing could send them.
   */
  comments?: ChartCommentsHost | null;
  /**
   * How the chart frames the latest bars after a load: `centered` keeps the
   * MarketView page's look (last bar mid-chart, room to the right) while the
   * chart is wide enough for that, and packs the bars with a modest gutter
   * below `NARROW_CENTERED_VIEW_PX`; `fill` packs them flush for a narrow
   * host such as a side panel. Policy in `defaultBarsView`.
   */
  defaultView?: DefaultBarsView;
  /** Offer the Light / Advanced (TradingView) switch. Off forces the light chart. */
  modeSwitcher?: boolean;
  /**
   * Called with the layer renderer's report after each painted frame (null
   * once no layer is on the chart). Only the snapshot page passes one: without
   * it the report is never computed.
   */
  onLayerFrame?: LayerFrameReporter;
  /**
   * Rendered first in the toolbar row, before the intervals: a host's ticker
   * legend. Inline content, laid on one line. The slot is the one flex item
   * in the row that gives: it takes what the controls leave and ellipsizes
   * past that, so the lead never pushes the controls over each other.
   */
  toolbarLead?: React.ReactNode;
  /**
   * When the lead's intrinsic width can have changed. The toolbar re-measures
   * its slots (a forced layout) whenever this changes; without it, on every
   * new `toolbarLead` node, which a live quote produces on every tick. A
   * host whose lead width follows its content's shape (`legendLeadShapeKey`)
   * passes that.
   */
  toolbarLeadKey?: string;
  /**
   * The room the lead asks of the toolbar row, which may differ from its
   * width: a lead with a part that gives way asks for less. Its full scroll
   * width by default. Keep its identity stable.
   */
  measureToolbarLead?: (lead: HTMLElement) => number;
  /** Rendered last in the toolbar row, after the chart's tools: a host's own actions. */
  toolbarTrail?: React.ReactNode;
  /** A second thin row under the toolbar, above the panes: a host's actions and figures. */
  toolbarSubrow?: React.ReactNode;
}

export interface MarketChartHandle {
  captureChart: () => Promise<Blob | null>;
  captureChartAsDataUrl: () => Promise<string | null>;
  getChartMetadata: () => Record<string, unknown> | null;
  /**
   * What the chart shows right now, as the chart view a chat message carries
   * (`chart_views`). Null in the Advanced (TradingView) mode, before bars load, and
   * while the chart has no size.
   */
  getViewForContext: () => ChartView | null;
  /**
   * Frame visible layers of the chart, named by their ids, by the shared
   * rule (`layerFrame`). False until they and the bars are there.
   */
  frameLayer: (layerIds: readonly string[]) => boolean;
  /**
   * Show a time window in the chart's convention (`YYYY-MM-DD` or
   * `YYYY-MM-DDTHH:MM`, exchange wall clock; `to` may be past the last bar).
   * False until bars are there or when a time is unreadable.
   */
  showTimeRange: (from: string, to: string) => boolean;
}

const NO_MAS: number[] = [];

const scrollWidthOf = (el: HTMLElement): number => el.scrollWidth;

/** Why the chart has no bars to show, each with its own copy. A failed read
 *  shows ours, never the transport's text ("Network Error", a status code). */
const CHART_ERROR_COPY = {
  intraday: 'marketView:chart.errorIntraday',
  notFound: 'marketView:chart.errorNotFound',
  load: 'marketView:chart.errorLoad',
} as const;

const MarketChart = React.memo(function MarketChart({
  symbol,
  interval = '1day',
  workspaceId,
  onIntervalChange,
  onCapture: _onCapture,
  onStockMeta,
  onMarketPhase,
  onChartFreshness,
  quoteData,
  earningsData,
  overlayData,
  stockMeta,
  liveTick,
  wsStatus: _wsStatus,
  marketStatus,
  snapshot,
  comments = null,
  defaultView = 'centered',
  modeSwitcher = true,
  onLayerFrame,
  toolbarLead,
  toolbarLeadKey,
  measureToolbarLead = scrollWidthOf,
  toolbarTrail,
  toolbarSubrow,
  ref,
}: MarketChartProps & { ref?: React.Ref<MarketChartHandle> }) {
  const { t } = useTranslation();
  const { theme } = useTheme();
  const ct = useChartTheme(theme as 'dark' | 'light');
  const providers = Array.isArray(marketStatus?.providers) ? marketStatus.providers as string[] : [];
  const supports4hInterval = marketStatus == null || providers.some(p => p !== 'yfinance');
  const rootRef = useRef<HTMLDivElement>(null);
  const chartContainerRef = useRef<HTMLDivElement>(null);
  const lightWrapperRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  // The same chart as state, for what subscribes to it from a child.
  const [chart, setChart] = useState<IChartApi | null>(null);
  const watermarkRef = useRef<ITextWatermarkPluginApi<Time> | null>(null);
  const rsiLabelRef = useRef<PaneLabelPrimitive | null>(null);
  // TODO: type properly — lightweight-charts series types are complex generics
  const candlestickSeriesRef = useRef<any>(null);
  const rsiSeriesRef = useRef<ISeriesApi<'Area'> | null>(null);
  const volumeSeriesRef = useRef<any>(null);
  const maSeriesRefs = useRef<Record<number, any>>({});
  const baselineSeriesRef = useRef<any>(null);
  const extHoursBgRef = useRef<ExtendedHoursBgPrimitive | null>(null);
  const extCloseLineRef = useRef<any>(null);
  // Signature of the last-applied session presentation (priceMark + close-line
  // price) — makes applySessionPresentation idempotent across its call sites.
  const appliedSessionRef = useRef<string | null>(null);
  // Server market phase mirrored into a ref so the imperative data paths
  // (WS ticks, updateSeriesData) read the freshest phase between renders.
  const marketPhaseRef = useRef<string | null>(null);
  const snapshotRef = useRef(snapshot);

  const [loading, setLoading] = useState<boolean>(true);
  const [scrollLoading, setScrollLoading] = useState<boolean>(false);
  const [error, setError] = useState<keyof typeof CHART_ERROR_COPY | null>(null);
  const [_lastUpdateTime, setLastUpdateTime] = useState<Date | null>(null);
  const [rsiValue, setRsiValue] = useState<string | null>(null);

  // Bottom-bar viewing-window preset (1D 5D … All). `activeRange` is the
  // highlighted button; `pendingRangeRef` carries a clicked preset across the
  // interval switch it triggers, so the load that follows applies the preset's
  // window instead of the default view.
  const [activeRange, setActiveRange] = useState<string | null>(null);
  const pendingRangeRef = useRef<string | null>(null);
  useEffect(() => {
    // A preset describes a view of the symbol it was clicked on.
    setActiveRange(null);
    pendingRangeRef.current = null;
  }, [symbol]);

  // Keep the periods when a group is hidden. Older preferences used [] for no MAs.
  const [maPeriods, setMaPeriods] = useState<number[]>(() => loadPref('maPeriods', DEFAULT_ENABLED_MA));
  const [showMa, setShowMa] = useState(() => maPeriods.length > 0 && loadPref<boolean>('showMa', true) !== false);
  const [rsiPeriod, setRsiPeriod] = useState<number>(() => loadPref('rsiPeriod', 14));
  const [showRsi, setShowRsi] = useState(() => loadPref<boolean>('showRsi', true) !== false);
  const enabledMaPeriods = showMa ? maPeriods : NO_MAS;
  const activeRsiPeriod = showRsi ? rsiPeriod : null;
  const [maValues, setMaValues] = useState<Record<number, string>>({});

  // Chart mode: 'custom' (our lightweight-charts) or 'tradingview' (full TV widget) (persisted)
  const [chartMode, setChartMode] = useState<string>(() => loadPref('chartMode', 'custom'));
  // Mobile only ever shows the Light chart — the Advanced (TradingView) embed is
  // dropped on phones. `effectiveChartMode` is what every behavioural consumer
  // reads so the light chart stays fully live on mobile, while the raw
  // `chartMode` (and its toggle/pref) is preserved for the desktop switcher.
  const isMobile = useIsMobile();
  const showModeSwitch = !isMobile && modeSwitcher;
  const effectiveChartMode = showModeSwitch ? chartMode : 'custom';

  // Chart feature toggles (persisted)
  const [priceScaleMode, setPriceScaleMode] = useState<number>(() => loadPref('priceScaleMode', PriceScaleMode.Normal));
  const [magnetMode, setMagnetMode] = useState<boolean>(() => loadPref('magnetMode', false));
  const [preferredStyle, setPriceStyle] = useState<PriceStyle>(() => {
    const saved = z.object({
      candle: z.catch(z.enum(candleTypes), 'standard'),
      volumeOverlays: z.catch(z.array(z.enum(volumeTypes)).check(z.refine(v => new Set(v).size === v.length)), ['session']),
    }).safeParse(loadPref('priceStyle', null));
    return saved.success ? saved.data : { candle: 'standard', volumeOverlays: ['session'] };
  });
  // No finer source exists at 1m. Keep the preference for the next interval.
  const priceStyle = useMemo<PriceStyle>(() =>
    interval === '1min' && preferredStyle.candle === 'volume-profile'
      ? { ...preferredStyle, candle: 'standard' } : preferredStyle, [interval, preferredStyle]);
  const showVolume = priceStyle.volumeOverlays?.includes('session') ?? true;
  const displayRef = useRef<PriceDisplay | null>(null);
  const priceStyleRef = useRef(priceStyle);
  const [showBaseline, setShowBaseline] = useState<boolean>(false);
  const [annotationsVisible, setAnnotationsVisible] = useState<boolean>(() => loadPref('annotationsVisible', false));
  const [overlayVisibility, setOverlayVisibility] = useState<OverlayVisibility>(
    () => loadPref('overlayVisibility', { earnings: false, grades: false, priceTargets: false }),
  );

  // Responsive compact mode — based on actual chart container width, not viewport
  // Toolbar collapse tier by container width. As space shrinks the toolbar
  // sacrifices items in priority order (least → most important): indicator
  // values (1) → scale/view tools (2) → indicators + tools dropdowns (3) →
  // mode switch into the menu (4, phone widths) → the primary intervals into
  // their dropdown (5). The selection tools always stay inline. Hidden actionable items move into the overflow menu.
  // A host's lead and trail take room the tiers were sized without, so the
  // width they see is the container minus those slots. Slots are measured by
  // scrollWidth: the row clips the lead when it is short of room, and the
  // tier has to see what the lead asks for rather than what it got, or a
  // clipped lead reads as spare room and the tier loosens into it.
  const [toolbarLevel, setToolbarLevel] = useState<ToolbarTier>(0);
  const toolbarSlotsRef = useRef<{ lead: HTMLDivElement | null; trail: HTMLDivElement | null }>({ lead: null, trail: null });
  const toolbarObserverRef = useRef<ResizeObserver | null>(null);
  const measureToolbar = useCallback(() => {
    const el = rootRef.current;
    if (!el) return;
    const { lead, trail } = toolbarSlotsRef.current;
    const w = el.clientWidth - (lead ? measureToolbarLead(lead) : 0) - (trail?.scrollWidth ?? 0);
    setToolbarLevel((cur) => selectToolbarTier(w, cur));
  }, [measureToolbarLead]);
  // A slot arrives with the host's content, which may be after the chart has
  // mounted, so the observer follows the slot element rather than the mount.
  const slotRef = useCallback((key: 'lead' | 'trail') => (node: HTMLDivElement | null) => {
    const prev = toolbarSlotsRef.current[key];
    if (prev && prev !== node) toolbarObserverRef.current?.unobserve(prev);
    toolbarSlotsRef.current[key] = node;
    if (node) toolbarObserverRef.current?.observe(node);
  }, []);
  const toolbarLeadRef = useMemo(() => slotRef('lead'), [slotRef]);
  const toolbarTrailRef = useMemo(() => slotRef('trail'), [slotRef]);
  useEffect(() => {
    const el = rootRef.current;
    if (!el) return;
    const ro = new ResizeObserver(measureToolbar);
    toolbarObserverRef.current = ro;
    ro.observe(el);
    const { lead, trail } = toolbarSlotsRef.current;
    if (lead) ro.observe(lead);
    if (trail) ro.observe(trail);
    return () => {
      ro.disconnect();
      toolbarObserverRef.current = null;
    };
  }, [measureToolbar]);
  // The observer reports a slot's box, and a lead that already fills its line
  // keeps the same box when its content grows (an after-hours pair appears,
  // the status text changes) or when the slot is removed. Its scrollWidth is
  // what the tier reads, so a change to what fills the slots re-measures
  // before paint. A host that keys the lead's shape narrows that to the
  // changes that can move its width.
  const leadShape = toolbarLeadKey ?? toolbarLead;
  useLayoutEffect(() => { measureToolbar(); }, [measureToolbar, leadShape, toolbarTrail]);

  const [openMenu, setOpenMenu] = useState<ToolbarMenu | null>(null);
  const openMenuRef = useRef<HTMLDivElement>(null);
  useOnClickOutside(openMenuRef, () => setOpenMenu(null), openMenu !== null);
  function toggleMenu(menu: ToolbarMenu) {
    setOpenMenu((current) => current === menu ? null : menu);
  }
  // The overflow menu disappears when the chart widens.
  if (toolbarLevel < 2 && openMenu === 'view') setOpenMenu(null);

  const [disabledTooltip, setDisabledTooltip] = useState<string | null>(null);
  const disabledTooltipTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Crosshair tooltip state — external store, not useState: the crosshair
  // fires per raw mousemove, and a setState here re-renders this entire
  // component per pixel. Only CrosshairTooltipLayer subscribes.
  const tooltipStoreRef = useRef<ValueStore<CrosshairTooltipState> | null>(null);
  tooltipStoreRef.current ??= createValueStore<CrosshairTooltipState>({ visible: false, x: 0, y: 0, data: null });
  const tooltipStore = tooltipStoreRef.current;

  // Refs for stable callbacks (avoid stale closures)
  const enabledMaPeriodsRef = useRef(enabledMaPeriods);
  const rsiPeriodRef = useRef(activeRsiPeriod);

  // Track current interval for use inside stable callbacks (avoids stale closures)
  const intervalRef = useRef(interval);
  const defaultViewRef = useRef(defaultView);

  // Keep refs synced with state
  useEffect(() => { enabledMaPeriodsRef.current = enabledMaPeriods; }, [enabledMaPeriods]);
  useEffect(() => { rsiPeriodRef.current = activeRsiPeriod; }, [activeRsiPeriod]);
  useEffect(() => { intervalRef.current = interval; }, [interval]);
  useEffect(() => { defaultViewRef.current = defaultView; }, [defaultView]);
  useEffect(() => { snapshotRef.current = snapshot; }, [snapshot]);
  const symbolRef = useRef(symbol);
  useEffect(() => { symbolRef.current = symbol; }, [symbol]);

  // Persist user preferences to localStorage
  useEffect(() => { savePref('maPeriods', maPeriods); }, [maPeriods]);
  useEffect(() => { savePref('showMa', showMa); }, [showMa]);
  useEffect(() => { savePref('showRsi', showRsi); }, [showRsi]);
  useEffect(() => { savePref('rsiPeriod', rsiPeriod); }, [rsiPeriod]);
  useEffect(() => { savePref('chartMode', chartMode); }, [chartMode]);
  useEffect(() => { savePref('overlayVisibility', overlayVisibility); }, [overlayVisibility]);
  useEffect(() => { savePref('priceScaleMode', priceScaleMode); }, [priceScaleMode]);
  useEffect(() => { savePref('magnetMode', magnetMode); }, [magnetMode]);
  useEffect(() => { savePref('annotationsVisible', annotationsVisible); }, [annotationsVisible]);

  // Keep chart theme ref synced for stable callbacks
  const ctRef = useRef(ct);
  useEffect(() => { ctRef.current = ct; }, [ct]);

  // RSI incremental-update refs
  const rsiSmoothingRef = useRef<RSIState | null>(null);          // Wilder state { avgGain, avgLoss, lastClose, period }
  const prevBarSmoothingRef = useRef<RSIState | null>(null);       // State *before* current bar (for same-bar re-updates)
  const rsiDataMapRef = useRef<Map<number, number>>(new Map());        // time->rsiValue for O(1) crosshair lookup

  // Track when the last WS live tick was applied (for REST polling fallback)
  const lastLiveTickTimeRef = useRef<number>(0);
  const gapFillDoneRef = useRef<boolean>(false);  // gap fill between REST data and first WS tick
  const gapFillRetryRef = useRef<number>(0);    // retry count for gap fill attempts
  const gapFillInProgressRef = useRef<boolean>(false);  // prevent concurrent gap fill fetches
  // Aggregation buffer for building 1m candles from second-level WS ticks
  const minuteAggRef = useRef<ChartDataBar>({ time: 0, open: 0, high: 0, low: 0, close: 0, volume: 0 });

  // Currency-aware price labels — the hook owns the {state + mirrored ref} pair,
  // the symbol-reset, and the protocol-meta upgrade. `priceFormatRef` feeds the
  // chart's (creation-time) price formatter so the axis follows the currency
  // without re-creating the series.
  const { displayCurrency, priceFormatRef, onCurrencyMeta } = useCurrencyDisplay(symbol);

  // Refs for scroll-based loading
  const allDataRef = useRef<ChartDataBar[]>([]);
  const oldestDateRef = useRef<number | null>(null);
  const olderLoadRef = useRef<{ checkMa: boolean } | null>(null);

  // Ref for the staged (stage 2) background backfill
  const stage2AbortRef = useRef<AbortController | null>(null);

  // Chart data state for hooks
  const [chartDataForHooks, setChartDataForHooks] = useState<ChartDataBar[]>([]);
  // The bars the agent's layers read: these, and the forming bar again whenever
  // a live fold moves its high or low, so a forecast's verdict follows the live
  // candle (useStableBars keeps the grid, so only the verdicts repaint).
  const [layerBars, setLayerBars] = useState<ChartDataBar[]>([]);

  // --- Price lines via hook ---
  const priceTargetsForAnnotations = overlayVisibility.priceTargets ? (overlayData?.priceTargets as any) : null;
  useChartAnnotations(candlestickSeriesRef, stockMeta, quoteData, priceTargetsForAnnotations, annotationsVisible, symbol);

  // Mount the RSI pane before layers reconcile. A layer may already occupy
  // index 1, so append a new pane and move it ahead of the layer panes.
  useEffect(() => {
    if (!chart || !showRsi) return;
    const colors = ctRef.current;
    const series = chart.addSeries(AreaSeries, {
      lineColor: colors.rsiLine,
      topColor: colors.rsiTop,
      bottomColor: colors.rsiBottom,
      lineWidth: 2,
      lastValueVisible: true,
      priceLineVisible: false,
      priceFormat: { type: 'price', precision: 0, minMove: 1 },
    }, chart.panes().length);
    series.priceScale().applyOptions({ scaleMargins: { top: 0.15, bottom: 0.15 }, entireTextOnly: true });
    const pane = series.getPane();
    pane.moveTo(1);
    pane.setStretchFactor(0.5);
    const label = new PaneLabelPrimitive('', colors.text, `12px ${getComputedStyle(chart.chartElement()).fontFamily || 'sans-serif'}`);
    pane.attachPrimitive(label);
    rsiSeriesRef.current = series;
    rsiLabelRef.current = label;
    return () => {
      pane.detachPrimitive(label);
      chart.removeSeries(series);
      rsiSeriesRef.current = null;
      rsiLabelRef.current = null;
      rsiSmoothingRef.current = null;
      prevBarSmoothingRef.current = null;
      rsiDataMapRef.current.clear();
    };
  }, [chart, showRsi]);

  // --- Agent chart layers: drawn here, before the load effect, as the other overlays are ---
  const isCustom = effectiveChartMode === 'custom';
  const layerChartKey = chartKeyFor(workspaceId, symbol, interval);
  // Comments are kept on the chart its layers are drawn on, and only the Light chart draws them.
  const chartId = chartIdFor(symbol, interval);
  const chartComments = useChartComments(comments, isCustom, { workspaceId, chartId });
  // What the chart plots itself, so a layer's copy of it is not drawn twice.
  const layerBuiltins = useMemo(() => ({ rsiPeriod: activeRsiPeriod, maPeriods: enabledMaPeriods, volume: showVolume }), [activeRsiPeriod, enabledMaPeriods, showVolume]);
  const layerDrawing = useChartLayerDrawing({
    chartRef,
    seriesRef: candlestickSeriesRef,
    chartData: layerBars,
    chartKey: layerChartKey,
    interval,
    theme,
    enabled: isCustom,
    builtins: layerBuiltins,
    onFrame: onLayerFrame,
  });

  // --- Series markers via hook (earnings + grades + layer markers) ---
  useChartOverlays(candlestickSeriesRef, chartDataForHooks as any, earningsData as any, overlayData as any, overlayVisibility as any, symbol, layerDrawing.markers, theme as 'dark' | 'light');


  // --- Session presentation (the one writer) ---
  // deriveMarketSession (lib/bars/marketSession) makes every "what does the
  // price on screen represent" decision and sessionPresentation (utils) words
  // it; this callback is the only writer of the series' last-value line
  // styling and the official-close reference line. Idempotent via
  // appliedSessionRef, so state-driven effects and the imperative data paths
  // can all call it freely.
  const applySessionPresentation = useCallback((head: Pick<ChartDataBar, 'time' | 'tradeDay'>) => {
    const series = candlestickSeriesRef.current;
    if (!series) return;

    const session = deriveMarketSession({
      symbol: symbolRef.current,
      interval: intervalRef.current,
      phase: marketPhaseRef.current,
      headBarTime: head.time, headTradeDay: head.tradeDay,
    });
    const { line, closePrice, signature } = sessionPresentation(session, marketPhaseRef.current, snapshotRef.current);
    if (signature === appliedSessionRef.current) return;
    appliedSessionRef.current = signature;
    // The native candle color is transparent while a custom glyph is drawn.
    const kind = priceStyleRef.current.candle;
    series.applyOptions(kind && kind !== 'standard' && !line.priceLineColor
      ? { ...line, priceLineColor: CLOSE_LINE_COLOR } : line);

    if (extCloseLineRef.current) {
      try { series.removePriceLine(extCloseLineRef.current); } catch (_) { /* ok */ }
      extCloseLineRef.current = null;
    }
    if (closePrice != null) {
      extCloseLineRef.current = series.createPriceLine({
        price: closePrice,
        title: 'Close',
        color: CLOSE_LINE_COLOR,
        lineWidth: 1,
        lineStyle: LineStyle.Dashed,
        axisLabelVisible: true,
      });
    }
  }, []);

  // --- Live tick updates from WS (custom/Light mode only) ---
  // 1min aggregates the second-level WS ticks into its forming bar natively;
  // 5min–4hour fold the finer WS aggregate into the coarser forming bucket.
  // 1day uses the quote layer (a separate effect below). Everything else has
  // no live feed.
  useEffect(() => {
    if (!liveTick || !candlestickSeriesRef.current) return;
    if (effectiveChartMode !== 'custom') return;
    const isFoldInterval = WS_FOLD_INTERVALS.has(interval);
    if (interval !== '1min' && !isFoldInterval) return;

    const { time, open, high, low, close, volume } = liveTick;
    if (!time || close == null) return;

    const data = allDataRef.current;

    // Track when WS last delivered a usable tick (used by REST polling fallback)
    lastLiveTickTimeRef.current = Date.now();

    // Coarser intervals (5min–4hour): fold the finer WS aggregate into the
    // forming bucket rather than appending it natively. foldMinuteBar returns a
    // NEW array only when the forming bar actually changed (in-bucket OHLCV
    // update, or a rollover append); a late/out-of-order tick returns the same
    // ref → no-op. We drive the forming bar with a surgical series.update() so
    // zoom is preserved; MA/RSI/extended-hours on the forming bar refresh on
    // bucket rollover and on the periodic reconcile poll (≤60s), which also
    // corrects any fold drift.
    if (isFoldInterval) {
      const folded = foldMinuteBar(data, { time, open, high, low, close, volume }, INTERVAL_SECONDS[interval]);
      if (folded !== data) {
        allDataRef.current = folded;
        if (folded.length !== data.length) {
          // Bucket rollover — the previous bar just finalized. Full redraw so
          // MA/RSI/ext-hours extend past it; while WS stays healthy the REST
          // poll runs only as the ≤60s reconcile, so nothing else recomputes
          // them promptly. Once per bucket (5–240 min) and updateSeriesData
          // never touches the zoom.
          updateSeriesData(folded);
          return;
        }
        const head = folded[folded.length - 1];
        candlestickSeriesRef.current.update({
          time: head.time, open: head.open, high: head.high, low: head.low, close: head.close,
        });
        const was = data[data.length - 1];
        if (!was || was.high !== head.high || was.low !== head.low) setLayerBars(folded);
        if (volumeSeriesRef.current) {
          const ct = ctRef.current;
          const ext = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(interval) && getExtendedHoursType(head.time);
          const up = head.close >= head.open;
          volumeSeriesRef.current.update({
            time: head.time,
            value: head.volume,
            color: ext ? (up ? ct.extVolumeUp : ct.extVolumeDown) : (up ? ct.upColor : ct.downColor),
          });
        }
      }
      return;
    }

    // Gap fill: if there's a gap between REST data and first WS tick,
    // fetch REST data to fill it.  Retries up to 3 times with concurrency guard.
    if (!gapFillDoneRef.current && !gapFillInProgressRef.current && data.length > 0) {
      const lastDataTime = data[data.length - 1].time;
      const gapSec = time - lastDataTime;
      const gapThreshold = 120;
      if (gapSec > gapThreshold) {
        gapFillRetryRef.current += 1;
        if (gapFillRetryRef.current > 3) {
          gapFillDoneRef.current = true;  // give up after 3 attempts
        } else {
          gapFillInProgressRef.current = true;
          (async () => {
            try {
              // lastDataTime is a chart time (venue wall clock as fake UTC);
              // requests select by trade date, which starts the evening before.
              const fromDate = symbolTradeDateOfChartSec(lastDataTime, symbol);
              const toDate = symbolTradeDate(Date.now(), symbol);
              const sym = symbol;
              const iv = interval;
              const result = await fetchStockData(sym, iv, fromDate, toDate);
              // symbol OR interval changed mid-flight — bars from another
              // granularity must not merge into the current series
              if (symbolRef.current !== sym || intervalRef.current !== iv) return;
              const fillData = result?.data;
              if (Array.isArray(fillData) && fillData.length > 0) {
                // Merge: insert bars that fill the gap (between old last bar and current last bar)
                const existingTimes = new Set(allDataRef.current.map(b => b.time));
                const newBars = fillData.filter(b => !existingTimes.has(b.time));
                if (newBars.length > 0) {
                  const merged = [...allDataRef.current, ...newBars].sort((a, b) => a.time - b.time);
                  // Deduplicate by time (keep last occurrence)
                  const deduped = [];
                  const seen = new Set();
                  for (let i = merged.length - 1; i >= 0; i--) {
                    if (!seen.has(merged[i].time)) {
                      seen.add(merged[i].time);
                      deduped.push(merged[i]);
                    }
                  }
                  deduped.reverse();
                  allDataRef.current = deduped;
                  updateSeriesData(deduped);
                  // Only mark done if we actually bridged the gap
                  const lastFilled = deduped[deduped.length - 1]?.time || 0;
                  if (lastFilled >= time - gapThreshold) {
                    gapFillDoneRef.current = true;
                  }
                  // else: leave false → retry on next tick
                }
              }
            } catch (err) {
              console.debug('Gap fill attempt', gapFillRetryRef.current, 'failed:', err);
            } finally {
              gapFillInProgressRef.current = false;
            }
          })();
        }
      } else {
        gapFillDoneRef.current = true;  // no gap, mark as done
      }
    }

    // Aggregate second-level WS ticks into the forming 1-minute candle. 1min
    // is the only interval that reaches here (coarser intervals folded above;
    // 1day uses the quote layer).
    const minuteTime = Math.floor(time / 60) * 60;
    const agg = minuteAggRef.current;
    if (minuteTime === agg.time) {
      agg.high = Math.max(agg.high, high);
      agg.low = Math.min(agg.low, low);
      agg.close = close;
      agg.volume += volume;
    } else {
      agg.time = minuteTime;
      agg.open = open;
      agg.high = high;
      agg.low = low;
      agg.close = close;
      agg.volume = volume;
    }
    const barTime = agg.time;
    const barOpen = agg.open;
    const barHigh = agg.high;
    const barLow = agg.low;
    const barClose = agg.close;
    const barVolume = agg.volume;

    // Skip out-of-order ticks — series.update() only accepts time >= last bar.
    // Guard uses barTime (post-aggregation) rather than raw time to prevent
    // crashes when minute-flooring produces a time older than the last bar
    // (e.g. right after an interval switch).
    if (data.length > 0 && barTime < data[data.length - 1].time) return;

    // Update candlestick series in-place (same time = update, newer = append)
    candlestickSeriesRef.current.update({ time: barTime, open: barOpen, high: barHigh, low: barLow, close: barClose });

    const ext = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(interval) && getExtendedHoursType(barTime);
    const up = barClose >= barOpen;
    const ct = ctRef.current;
    if (volumeSeriesRef.current) {
      volumeSeriesRef.current.update({
        time: barTime,
        value: barVolume,
        color: ext
          ? (up ? ct.extVolumeUp : ct.extVolumeDown)
          : (up ? ct.upColor : ct.downColor),
      });
    }

    // Keep allDataRef in sync (data already declared above for the time guard)
    const isSameBar = data.length > 0 && data[data.length - 1].time === barTime;
    const was = isSameBar ? data[data.length - 1] : null;
    if (isSameBar) {
      data[data.length - 1] = { time: barTime, open: barOpen, high: barHigh, low: barLow, close: barClose, volume: barVolume };
    } else if (!data.length || barTime > data[data.length - 1].time) {
      data.push({ time: barTime, open: barOpen, high: barHigh, low: barLow, close: barClose, volume: barVolume });
    }
    // The layers read their bars by identity, and this array is edited in
    // place, so hand them a copy when the forming bar's range moves.
    if (!was || was.high !== barHigh || was.low !== barLow) setLayerBars(data.slice());

    // Keep extended-hours background in sync with live bars
    if (ext && extHoursBgRef.current) {
      extHoursBgRef.current.setRegions(computeExtendedHoursRegions(data as unknown as ChartConstDataPoint[]));
    }

    // Keep the session presentation in sync with live bars
    applySessionPresentation({ time: barTime });

    // Incremental RSI update
    if (rsiSmoothingRef.current && rsiSeriesRef.current) {
      if (isSameBar) {
        // Same bar updated — recalculate from state *before* this bar was first applied
        if (prevBarSmoothingRef.current) {
          const { value, state } = updateRSIIncremental(prevBarSmoothingRef.current, barClose);
          rsiSmoothingRef.current = state;
          rsiSeriesRef.current.update({ time: barTime as UTCTimestamp, value });
          rsiDataMapRef.current.set(barTime, value);
          setRsiValue(value.toFixed(0));
        }
      } else {
        // New bar — advance smoothing state
        prevBarSmoothingRef.current = rsiSmoothingRef.current;
        const { value, state } = updateRSIIncremental(rsiSmoothingRef.current, barClose);
        rsiSmoothingRef.current = state;
        rsiSeriesRef.current.update({ time: barTime as UTCTimestamp, value });
        rsiDataMapRef.current.set(barTime, value);
        setRsiValue(value.toFixed(0));
      }
    }
  }, [liveTick, interval, effectiveChartMode, applySessionPresentation]);

  // --- Venue market phase (server calendar authority) ---
  // Seeded by the initial load, refreshed by every delta poll (plus the
  // next_change_at boundary poll, so it flips at the bell). Mirrored into
  // marketPhaseRef for the imperative data paths and lifted to the parent for
  // the header badge.
  const [marketPhase, setMarketPhase] = useState<string | null>(null);
  useEffect(() => {
    marketPhaseRef.current = null;
    setMarketPhase(null);
  }, [symbol]);
  useEffect(() => { onMarketPhase?.(marketPhase); }, [marketPhase, onMarketPhase]);

  const daily = useRef<DailySource | undefined>(undefined);
  // --- Live quote fold for the 1day interval ---
  // Daily bars have no WS aggregate feed, so the head daily bar is kept live by
  // folding the shared snapshot quote (close/high/low/volume) into it. The quote
  // cache is itself kept live by WS write-through, so this fires sub-minute. Bar
  // creation stays REST-owned — update-only via a surgical series.update so zoom
  // is preserved. Deliberately does NOT touch lastLiveTickTimeRef, so the 60s
  // REST poll still runs as the authoritative correction (MA/RSI + drift).
  const { quote: dayQuote } = useQuote(symbol, {
    isIndex: isIndexFamilySpelling(symbol),
    enabled: interval === '1day' && effectiveChartMode === 'custom',
  });
  useEffect(() => {
    if (interval !== '1day' || effectiveChartMode !== 'custom') return;
    if (!dayQuote || !candlestickSeriesRef.current) return;
    const prev = allDataRef.current;
    if (!prev.length) return;
    const source = daily.current;
    if (!source || source.head.time !== prev.at(-1)?.time) return;
    const head = dailyCandle(symbolRef.current, { ...source, phase: marketPhase }, dayQuote, undefined,
      { source, bar: prev[prev.length - 1] });
    if (head === source.head) return;
    const folded = [...prev.slice(0, -1), head];
    allDataRef.current = folded;
    candlestickSeriesRef.current.update({
      time: head.time, open: head.open, high: head.high, low: head.low, close: head.close,
    });
    const was = prev[prev.length - 1];
    if (!was || was.high !== head.high || was.low !== head.low) setLayerBars(folded);
    if (volumeSeriesRef.current) {
      const ct = ctRef.current;
      const up = head.close >= head.open;
      volumeSeriesRef.current.update({ time: head.time, value: head.volume, color: up ? ct.upColor : ct.downColor });
    }
  }, [dayQuote, interval, marketPhase, effectiveChartMode]);

  // Temporarily reveal the hidden Light chart for capture, then restore.
  // Since it's behind the TV widget (z-index: -1), no visual flash occurs.
  const revealForCapture = useCallback(async <T,>(fn: () => Promise<T>): Promise<T> => {
    const wrapper = lightWrapperRef.current;
    const needsReveal = wrapper && wrapper.classList.contains('light-chart-hidden');
    if (needsReveal) wrapper.style.visibility = 'visible';
    try {
      return await fn();
    } finally {
      if (needsReveal) wrapper.style.visibility = '';
    }
  }, []);

  // Re-apply when the snapshot's official-close inputs move — the signature
  // carries the close-line price, so an unchanged snapshot is a no-op.
  useEffect(() => {
    const data = allDataRef.current;
    if (data.length > 0) applySessionPresentation(data[data.length - 1]);
  }, [snapshot?.previous_close, snapshot?.regular_trading_change, applySessionPresentation]);

  // State-driven re-derivation: phase updates (delta/boundary polls), REST
  // reloads, and the sub-minute dayQuote cadence (which flips the 1day settled
  // label at session boundaries without a data reload). The imperative data
  // paths (WS ticks, updateSeriesData) cover the moments between renders.
  useEffect(() => {
    if (effectiveChartMode !== 'custom') return;
    const data = allDataRef.current;
    if (data.length > 0) applySessionPresentation(data[data.length - 1]);
  }, [chartDataForHooks, dayQuote, marketPhase, interval, symbol, effectiveChartMode, applySessionPresentation]);

  // --- Update series data helper (used by both initial load and scroll load) ---
  const updateSeriesData = useCallback((data: ChartDataBar[]) => {
    const ct = ctRef.current;
    const applyExt = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(intervalRef.current);

    // Candlestick
    if (candlestickSeriesRef.current) {
      candlestickSeriesRef.current.setData(data);
    }

    // Volume histogram — dim extended-hours bars
    if (volumeSeriesRef.current) {
      volumeSeriesRef.current.setData(data.map((d, i) => {
        const up = i > 0 && d.close >= data[i - 1].close;
        const ext = applyExt && getExtendedHoursType(d.time);
        return {
          time: d.time,
          value: d.volume || 0,
          color: ext
            ? (up ? ct.extVolumeUp : ct.extVolumeDown)
            : (up ? ct.volumeUp : ct.volumeDown),
        };
      }));
    }

    // Extended-hours background shading
    if (extHoursBgRef.current) {
      if (applyExt) {
        extHoursBgRef.current.setRegions(computeExtendedHoursRegions(data as unknown as ChartConstDataPoint[]));
        extHoursBgRef.current.setColors(extBgColors(ct));
      } else {
        extHoursBgRef.current.setRegions([]);
      }
    }

    // Session presentation (last-value line + after-hours close line)
    if (data.length > 0) {
      applySessionPresentation(data[data.length - 1]);
    }

    // All MAs — compute all enabled, clear disabled
    const enabled = enabledMaPeriodsRef.current;
    const newMaValues: Record<number, string> = {};
    MA_CONFIGS.forEach(({ period }) => {
      const series = maSeriesRefs.current[period];
      if (!series) return;
      if (enabled.includes(period)) {
        const maData = calculateMA(data as unknown as OHLCDataPoint[], period);
        series.setData(maData);
        const last = maData[maData.length - 1]?.value;
        if (last != null) newMaValues[period] = last.toFixed(2);
      } else {
        series.setData([]);
      }
    });
    setMaValues(newMaValues);

    // RSI — compute and store smoothing state for incremental updates
    const currentRsiPeriod = rsiPeriodRef.current;
    const { data: rsiData, state: rsiState } = currentRsiPeriod == null
      ? { data: [], state: null }
      : calculateRSI(data as unknown as OHLCDataPoint[], currentRsiPeriod);

    rsiSmoothingRef.current = rsiState;
    prevBarSmoothingRef.current = rsiState; // reset: full recalc, no "previous bar" distinction
    const map = new Map();
    for (const pt of rsiData) map.set(pt.time, pt.value);
    rsiDataMapRef.current = map;

    // Too few bars for the period clears the line rather than leaving the
    // previous period's under the new caption.
    const lastRsi = rsiData[rsiData.length - 1]?.value;
    setRsiValue(lastRsi != null ? lastRsi.toFixed(0) : null);
    rsiSeriesRef.current?.setData(rsiData as AreaData<Time>[]);

    // Update chart data state for overlay hooks
    setChartDataForHooks(data);
    setLayerBars(data);
  }, [applySessionPresentation]);

  // --- Live forming-bar delta-poll (shared controller) ---
  // The hook owns the watermark + reconcile cursors; the component owns bar
  // storage (allDataRef) and the WS tick clock (lastLiveTickTimeRef, written by
  // the fold effect above). Runs only in the custom (Light) chart mode. See
  // useLiveBars for the reconcile/skip invariants. `seedMeta` seeds the
  // watermark + currency from the initial loader's metadata. A series rebuilt
  // server-side re-runs that loader (`historyEpoch`), never a splice.
  const [historyEpoch, setHistoryEpoch] = useState(0);
  const { seedMeta, loadFailed } = useLiveBars(symbol, interval, {
    enabled: effectiveChartMode === 'custom',
    dataRef: allDataRef,
    lastWsTickRef: lastLiveTickTimeRef,
    onMeta: onCurrencyMeta,
    onFreshness: onChartFreshness,
    onRebuilt: () => setHistoryEpoch((n) => n + 1),
    onPhase: (phase) => {
      // Ref first: the imperative data paths must read the fresh phase
      // before React commits the state update.
      marketPhaseRef.current = phase;
      setMarketPhase(phase);
    },
    reconcileDaily: (head, phase, started) => {
      const source = daily.current;
      const bar = allDataRef.current.at(-1);
      daily.current = dailySource(source, head, phase ?? marketPhaseRef.current, started);
      return dailyCandle(symbol, daily.current, dayQuote, undefined, source && bar ? { source, bar } : undefined);
    },
    onBars: (merged) => {
      updateSeriesData(merged);
      // Don't re-zoom on poll updates — preserve the user's scroll/zoom.
      setLastUpdateTime(new Date());
      setError(null);
    },
  });

  // --- Merge prepended data helper (shared by scroll-load & MA backfill) ---
  const mergePrependedData = useCallback((newData: ChartDataBar[] | null | undefined) => {
    if (!newData?.length) return;
    const { merged, prependedCount } = dedupeMergeByTime(allDataRef.current, newData);
    if (prependedCount === 0 && merged === allDataRef.current) return;
    allDataRef.current = merged;
    oldestDateRef.current = merged[0].time;
    const ts = chartRef.current?.timeScale();
    const savedRange = ts?.getVisibleLogicalRange();
    updateSeriesData(merged);
    if (ts && savedRange && prependedCount > 0) {
      ts.setVisibleLogicalRange({ from: savedRange.from + prependedCount, to: savedRange.to + prependedCount });
    }
  }, [updateSeriesData]);

  // A scroll can satisfy an MA request. Recheck the current periods after
  // it settles, including on failure, without retrying an empty page forever.
  const loadOlder = useCallback(async (reason: 'scroll' | 'ma') => {
    if (!oldestDateRef.current) return;
    if (olderLoadRef.current) {
      if (reason === 'ma') olderLoadRef.current.checkMa = true;
      return;
    }
    const load = { checkMa: reason === 'ma' };
    olderLoadRef.current = load;
    const fetchAndPrepend = async (days: number) => {
      if (!oldestDateRef.current) return;
      const { fromStr, toStr } = rangeBeforeOldest(oldestDateRef.current, days, timezoneForSymbol(symbol));
      try {
        const result = await fetchStockData(symbol, interval, fromStr, toStr);
        // A symbol, interval or history revision change invalidates the request.
        if (olderLoadRef.current === load) mergePrependedData(result.data);
      } catch (err) {
        console.warn('Chart history fetch failed:', err);
      }
    };
    try {
      if (reason === 'scroll') {
        setScrollLoading(true);
        await fetchAndPrepend(SCROLL_CHUNK_DAYS[interval] || 0);
      }
      while (olderLoadRef.current === load && load.checkMa) {
        load.checkMa = false;
        const deficit = Math.max(0, ...enabledMaPeriodsRef.current) - allDataRef.current.length;
        if (deficit <= 0) break;
        await fetchAndPrepend(Math.ceil((deficit / (BARS_PER_DAY[interval] || 1)) * 1.5));
      }
    } finally {
      if (olderLoadRef.current === load) {
        olderLoadRef.current = null;
        if (reason === 'scroll') setScrollLoading(false);
      }
    }
  }, [symbol, interval, mergePrependedData]);

  // --- Toggle handlers ---
  function toggleMaGroup() {
    if (!showMa) {
      const periods = maPeriods.length ? maPeriods : DEFAULT_ENABLED_MA;
      setMaPeriods(periods);
    }
    setShowMa(!showMa);
  }

  function handleToggleMa(period: number) {
    if (!enabledMaPeriods.includes(period)) {
      setMaPeriods([...enabledMaPeriods, period]);
      setShowMa(true);
    } else if (enabledMaPeriods.length === 1) {
      setShowMa(false);
    } else {
      setMaPeriods(enabledMaPeriods.filter(p => p !== period));
    }
  }

  // --- Effect 1: Chart creation (mount only) ---
  useEffect(() => {
    if (!chartContainerRef.current) return;

    const t0 = getChartTheme(theme);
    const chart = createChart(chartContainerRef.current, {
      layout: {
        background: { type: ColorType.Solid, color: t0.bg },
        textColor: t0.text,
        panes: { enableResize: true, separatorColor: t0.grid, separatorHoverColor: t0.grid },
      },
      autoSize: true,
      grid: {
        vertLines: { color: t0.grid },
        horzLines: { color: t0.grid },
      },
      crosshair: { mode: CrosshairMode.Normal },
      rightPriceScale: {
        borderColor: t0.grid,
        scaleMargins: { top: 0.1, bottom: 0.2 },
      },
      timeScale: {
        borderColor: t0.grid,
        timeVisible: true,
        secondsVisible: false,
      },
      handleScroll: {
        mouseWheel: true,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: false,
      },
    });
    chartRef.current = chart;
    setChart(chart);

    watermarkRef.current = createTextWatermark(chart.panes()[0], {
      horzAlign: 'center',
      vertAlign: 'center',
      lines: [{ text: symbolRef.current, color: t0.watermark, fontSize: 48 }],
    });

    const pane = createPricePane(chart, t0, {
      priceFormat: chartPriceFormat(priceFormatRef), volumeTop: 0.8, showVolumeLabel: true,
    });
    candlestickSeriesRef.current = pane.price;
    displayRef.current = pane.display;
    volumeSeriesRef.current = pane.volume;
    extHoursBgRef.current = new ExtendedHoursBgPrimitive();
    pane.price.attachPrimitive(extHoursBgRef.current);

    // All MA line series (curved)
    MA_CONFIGS.forEach(({ period, color }) => {
      maSeriesRefs.current[period] = chart.addSeries(LineSeries, {
        color,
        lineWidth: 1.5 as any,
        lineType: LineType.Curved,
        title: '',
        lastValueVisible: false,
        priceLineVisible: false,
      });
    });

    // Subscribe to crosshair move for tooltip
    chart.subscribeCrosshairMove((param: MouseEventParams) => {
      // `point` is pane-local, so a crosshair over the RSI pane would place
      // the OHLC tooltip at the wrong height; the tooltip is a price-pane thing.
      if (!param.time || !param.point || (param.paneIndex ?? 0) !== 0) {
        if (tooltipStore.get().visible) tooltipStore.set({ visible: false, x: 0, y: 0, data: null });
        return;
      }
      const candleData = param.seriesData.get(candlestickSeriesRef.current) as any;
      if (!candleData) {
        if (tooltipStore.get().visible) tooltipStore.set({ visible: false, x: 0, y: 0, data: null });
        return;
      }

      // Gather MA values from crosshair
      const maVals: Record<number, number> = {};
      const enabled = enabledMaPeriodsRef.current;
      MA_CONFIGS.forEach(({ period }) => {
        if (!enabled.includes(period)) return;
        const s = maSeriesRefs.current[period];
        if (!s) return;
        const val = param.seriesData.get(s) as any;
        if (val && val.value != null) maVals[period] = val.value;
      });

      const candleTime = (candleData.time ?? param.time) as number;
      const rsiVal = rsiDataMapRef.current.get(candleTime) ?? null;

      tooltipStore.set({
        visible: true,
        x: param.point.x,
        y: param.point.y,
        data: {
          time: candleTime,
          open: candleData.open,
          high: candleData.high,
          low: candleData.low,
          close: candleData.close,
          volume: candleData.volume,
          maValues: maVals,
          rsiValue: rsiVal,
        },
      });
    });


    return () => {
      displayRef.current = null;
      extHoursBgRef.current = null;
      extCloseLineRef.current = null;
      appliedSessionRef.current = null;
      candlestickSeriesRef.current = null;
      volumeSeriesRef.current = null;
      baselineSeriesRef.current = null;
      Object.keys(maSeriesRefs.current).forEach(k => { maSeriesRefs.current[Number(k)] = null; });
      watermarkRef.current = null;

      if (chartRef.current) {
        // Not removed here: the layer hooks below and the overlays this
        // renders still detach from it in their own cleanups.
        removeChartAfterCleanups(chartRef.current);
        chartRef.current = null;
        setChart(null);
      }
    };
    // priceFormatRef is a stable ref (from useCurrencyDisplay) — listed so
    // exhaustive-deps sees the formatter's read; its identity never changes, so
    // this stays a mount-only chart-creation effect.
  }, [priceFormatRef]); // Mount only

  // The price step is fixed when applied, and the served decimals land after
  // the series exists (first protocol header, symbol change).
  useEffect(() => {
    candlestickSeriesRef.current?.applyOptions({ priceFormat: chartPriceFormat(priceFormatRef) });
  }, [displayCurrency.decimals, priceFormatRef]);

  // --- Effect: Update watermark when symbol changes ---
  useEffect(() => {
    watermarkRef.current?.applyOptions({
      lines: [{ text: symbol, color: ct.watermark, fontSize: 48 }],
    });
  }, [symbol, ct.watermark]);

  // --- Effect: Re-apply theme colors when theme changes ---
  useEffect(() => {
    const chart = chartRef.current;
    if (chart) {
      chart.applyOptions({
        layout: {
          background: { type: ColorType.Solid, color: ct.bg },
          textColor: ct.text,
          panes: { separatorColor: ct.grid, separatorHoverColor: ct.grid },
        },
        grid: { vertLines: { color: ct.grid }, horzLines: { color: ct.grid } },
        rightPriceScale: { borderColor: ct.grid },
        timeScale: { borderColor: ct.grid },
      });
      if (baselineSeriesRef.current) {
        baselineSeriesRef.current.applyOptions({
          topLineColor: ct.baselineUp, topFillColor1: ct.baselineUpFill1, topFillColor2: ct.baselineUpFill2,
          bottomLineColor: ct.baselineDown, bottomFillColor1: ct.baselineDownFill1, bottomFillColor2: ct.baselineDownFill2,
        });
      }
      // Re-color volume bars (extended-hours aware)
      if (volumeSeriesRef.current && allDataRef.current.length > 0) {
        const data = allDataRef.current;
        const applyExt = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(intervalRef.current);
        volumeSeriesRef.current.setData(data.map((d, i) => {
          const up = i > 0 && d.close >= data[i - 1].close;
          const ext = applyExt && getExtendedHoursType(d.time);
          return {
            time: d.time, value: d.volume || 0,
            color: ext
              ? (up ? ct.extVolumeUp : ct.extVolumeDown)
              : (up ? ct.volumeUp : ct.volumeDown),
          };
        }));
      }
      // Update extended-hours background color on theme change
      if (extHoursBgRef.current) {
        extHoursBgRef.current.setColors(extBgColors(ct));
      }
    }
    if (rsiSeriesRef.current) {
      rsiSeriesRef.current.applyOptions({
        lineColor: ct.rsiLine, topColor: ct.rsiTop, bottomColor: ct.rsiBottom,
      });
    }
    rsiLabelRef.current?.setColor(ct.text);
  }, [ct]);

  useEffect(() => {
    priceStyleRef.current = priceStyle;
    candlestickSeriesRef.current?.applyOptions(pricePaint(ct, priceStyle));
    displayRef.current?.configure(showBaseline ? undefined : {
      colors: ct, style: priceStyle, bars: () => allDataRef.current,
    });
    appliedSessionRef.current = null;
    const last = allDataRef.current.at(-1);
    if (last) applySessionPresentation(last);
  }, [ct, priceStyle, showBaseline, applySessionPresentation]);

  // --- Effect: RSI pane caption follows the period and the latest value ---
  const rsiName = `RSI (${rsiPeriod})`;
  const rsiCaption = `${rsiName}: ${rsiValue ?? '\u2014'}`;
  useEffect(() => {
    rsiLabelRef.current?.setText(rsiCaption);
  }, [chart, showRsi, rsiCaption]);

  // --- Effect: Price scale mode ---
  useEffect(() => {
    if (chartRef.current) {
      chartRef.current.priceScale('right').applyOptions({ mode: priceScaleMode });
    }
  }, [priceScaleMode]);

  // --- Effect: Crosshair magnet mode ---
  useEffect(() => {
    if (chartRef.current) {
      chartRef.current.applyOptions({
        crosshair: { mode: magnetMode ? CrosshairMode.Magnet : CrosshairMode.Normal },
      });
    }
  }, [magnetMode]);

  // --- Effect: Baseline series toggle ---
  useEffect(() => {
    const chart = chartRef.current;
    if (!chart) return;

    if (showBaseline) {
      // Hide candlestick + volume, show baseline
      if (candlestickSeriesRef.current) {
        candlestickSeriesRef.current.applyOptions({ visible: false });
      }
      if (volumeSeriesRef.current) {
        volumeSeriesRef.current.applyOptions({ visible: false });
      }
      // Hide MAs too
      MA_CONFIGS.forEach(({ period }) => {
        const s = maSeriesRefs.current[period];
        if (s) s.applyOptions({ visible: false });
      });

      const prevClose = (quoteData?.previousClose || quoteData?.open) as number | undefined;
      const basePrice: number = prevClose || (allDataRef.current.length > 0 ? allDataRef.current[0].open : 0);

      if (!baselineSeriesRef.current) {
        baselineSeriesRef.current = chart.addSeries(BaselineSeries, {
          baseValue: { type: 'price', price: basePrice },
          topLineColor: ct.baselineUp,
          topFillColor1: ct.baselineUpFill1,
          topFillColor2: ct.baselineUpFill2,
          bottomLineColor: ct.baselineDown,
          bottomFillColor1: ct.baselineDownFill1,
          bottomFillColor2: ct.baselineDownFill2,
          lineWidth: 2,
        });
      } else {
        baselineSeriesRef.current.applyOptions({
          baseValue: { type: 'price', price: basePrice },
        });
      }

      // Set close-only data
      const data = allDataRef.current;
      if (data.length > 0) {
        baselineSeriesRef.current.setData(data.map((d) => ({ time: d.time, value: d.close })));
      }
    } else {
      // Show candlestick + volume + MAs, remove baseline
      if (candlestickSeriesRef.current) {
        candlestickSeriesRef.current.applyOptions({ visible: true });
      }
      if (volumeSeriesRef.current) {
        volumeSeriesRef.current.applyOptions({ visible: showVolume });
      }
      MA_CONFIGS.forEach(({ period }) => {
        const s = maSeriesRefs.current[period];
        if (s) s.applyOptions({ visible: true });
      });

      if (baselineSeriesRef.current) {
        try { chart.removeSeries(baselineSeriesRef.current); } catch (_) { /* ok */ }
        baselineSeriesRef.current = null;
      }
    }
  }, [showBaseline, quoteData, showVolume]);

  // --- Effect 2: Data loading (on symbol or interval change) ---
  useEffect(() => {
    const abortController = new AbortController();

    // Reset scroll-load state
    daily.current = undefined;
    allDataRef.current = [];
    oldestDateRef.current = null;
    setScrollLoading(false);
    gapFillDoneRef.current = false;
    gapFillRetryRef.current = 0;
    gapFillInProgressRef.current = false;
    minuteAggRef.current = { time: 0, open: 0, high: 0, low: 0, close: 0, volume: 0 };

    // Cancel any in-flight stage 2 backfill from previous symbol/interval
    stage2AbortRef.current?.abort();

    // The listener and its delayed request belong to this symbol and interval.
    let unsubscribeRange: (() => void) | undefined;
    let rangeTimer: ReturnType<typeof setTimeout> | undefined;

    // Reset baseline on symbol/interval change
    if (showBaseline) setShowBaseline(false);

    // Reset the session presentation on symbol/interval change
    if (extCloseLineRef.current && candlestickSeriesRef.current) {
      try { candlestickSeriesRef.current.removePriceLine(extCloseLineRef.current); } catch (_) { /* ok */ }
    }
    extCloseLineRef.current = null;
    appliedSessionRef.current = null;
    if (candlestickSeriesRef.current) {
      // Apply the reset inline (not via the applier): until the new symbol's
      // data lands there is no head bar to derive from, and the previous
      // symbol's "Pre"/"After" axis label must not linger (sticky-pill bug).
      candlestickSeriesRef.current.applyOptions(PRICE_LINE_RESET);
    }

    // Clear stale chart data so previous interval/symbol doesn't linger under an error
    const clearChartSeries = () => {
      if (candlestickSeriesRef.current) candlestickSeriesRef.current.setData([]);
      if (volumeSeriesRef.current) volumeSeriesRef.current.setData([]);
      if (rsiSeriesRef.current) rsiSeriesRef.current.setData([]);
      MA_CONFIGS.forEach(({ period }) => {
        const s = maSeriesRefs.current[period];
        if (s) s.setData([]);
      });
      setChartDataForHooks([]);
      setLayerBars([]);
      // Reset RSI incremental state on symbol/interval change
      rsiSmoothingRef.current = null;
      prevBarSmoothingRef.current = null;
      rsiDataMapRef.current = new Map();
      setRsiValue(null);
    };

    // Immediately clear stale data so the price scale resets for the new symbol
    clearChartSeries();
    const loadData = async () => {
      setLoading(true);
      setError(null);

      try {
        const maxMaPeriod = Math.max(...enabledMaPeriodsRef.current, 0);
        const { fromStr: fromDate, toStr: toDate } = computeInitialLoadRange(interval, {
          maxMaPeriod, tz: timezoneForSymbol(symbol),
        });

        const started = Date.now();
        const result = await fetchStockData(symbol, interval, fromDate, toDate, { signal: abortController.signal });

        if (abortController.signal.aborted) return;

        const data = result?.data || [];

        if (Array.isArray(data) && data.length > 0) {
          if (interval === '1day') daily.current = dailySource(undefined, data.at(-1)!, result.meta?.marketPhase ?? null, started);
          allDataRef.current = data;
          oldestDateRef.current = data[0].time;

          // Surface loader metadata: seed the delta-poll watermark + currency
          // through the shared controller (watermark) and the currency hook.
          seedMeta(result?.meta);

          updateSeriesData(data);

          // Apply the view: a pending bottom-bar preset wins (this load IS the
          // preset's interval switch); otherwise default view (auto-fit
          // barSpacing + latest bar centered).
          if (pendingRangeRef.current) {
            applyRangeView(pendingRangeRef.current);
            pendingRangeRef.current = null;
          } else {
            applyDefaultView();
          }
          if (chartRef.current) {
            chartRef.current.priceScale('right').applyOptions({ autoScale: true });
          }
          setLastUpdateTime(new Date());
          setError(null);

          // Subscribe to visible range changes for scroll-based loading (debounced)
          if (chartRef.current) {
            const timeScale = chartRef.current.timeScale();
            const onRange = (range: LogicalRange | null) => {
              clearTimeout(rangeTimer);
              rangeTimer = setTimeout(() => {
                if (!range) return;
                // Scroll-load: merge when near edge (20 bars from left)
                if (range.from <= SCROLL_LOAD_THRESHOLD) {
                  void loadOlder('scroll');
                }
              }, RANGE_CHANGE_DEBOUNCE_MS);
            };
            timeScale.subscribeVisibleLogicalRangeChange(onRange);
            unsubscribeRange = () => timeScale.unsubscribeVisibleLogicalRangeChange(onRange);
          }

          // --- Stage 2: background backfill ---
          const backfillDays = STAGE2_BACKFILL_DAYS[interval];
          if (backfillDays > 0 && oldestDateRef.current) {
            const stage2Abort = new AbortController();
            stage2AbortRef.current = stage2Abort;
            const capturedSym = symbol;

            // Yield to rendering before starting background fetch
            setTimeout(async () => {
              if (stage2Abort.signal.aborted || symbolRef.current !== capturedSym) return;

              // --- Backwards backfill: fetch prior days (+ MA lookback overhead) ---
              const maxMaPeriod = Math.max(...enabledMaPeriodsRef.current, 0);
              const maOverhead = Math.ceil((maxMaPeriod / (BARS_PER_DAY[interval] || 1)) * 1.5);
              const { fromStr, toStr } = rangeBeforeOldest(oldestDateRef.current!, backfillDays + maOverhead, timezoneForSymbol(capturedSym));

              try {
                const result = await fetchStockData(capturedSym, interval, fromStr, toStr, { signal: stage2Abort.signal });
                if (stage2Abort.signal.aborted || symbolRef.current !== capturedSym) return;
                if (result?.data?.length > 0) {
                  mergePrependedData(result.data);
                }
              } catch (err: unknown) {
                if (err instanceof Error && err.name !== 'AbortError' && err.name !== 'CanceledError') {
                  console.warn('Stage 2 backfill failed:', err);
                }
              }
            }, 50);
          }

        } else {
          // Silently downgrade 4H → 1H when provider doesn't support it
          if (interval === '4hour' && !supports4hInterval) {
            onIntervalChange?.('1hour');
            return;
          }
          // No bars, from an error or an empty answer: a reload a rebuild
          // asked for is sent again on the next poll tick.
          loadFailed();
          clearChartSeries();
          setError(result?.error ? 'load' : interval !== '1day' ? 'intraday' : 'notFound');
          if (typeof onStockMeta === 'function') onStockMeta(null);
        }
      } catch (err: unknown) {
        if (abortController.signal.aborted) return;
        // Silently downgrade 4H → 1H when provider doesn't support it
        if (interval === '4hour' && !supports4hInterval) {
          onIntervalChange?.('1hour');
          return;
        }
        console.error('Failed to load stock data:', err);
        clearChartSeries();
        setError('load');
      } finally {
        if (!abortController.signal.aborted) {
          setLoading(false);
        }
      }
    };

    loadData();

    return () => {
      abortController.abort();
      unsubscribeRange?.();
      clearTimeout(rangeTimer);
      olderLoadRef.current = null;
      stage2AbortRef.current?.abort();
    };
  }, [symbol, interval, historyEpoch, onStockMeta, updateSeriesData, loadOlder, mergePrependedData, seedMeta, loadFailed]);

  // --- Effect 3: TimeScale options per interval ---
  useEffect(() => {
    const isIntraday = interval !== '1day';
    const showSeconds = interval === '1min';
    const opts = { timeVisible: isIntraday, secondsVisible: showSeconds };
    if (chartRef.current) chartRef.current.applyOptions({ timeScale: opts });
  }, [interval]);

  // --- Agent chart layers: framed, explained, listed (drawn above) ---
  // Placed after the load effect (see `useChartLayerIntegration`).
  const chartLayers = useChartLayerIntegration({
    drawing: layerDrawing,
    chart,
    chartRef,
    seriesRef: candlestickSeriesRef,
    containerRef: chartContainerRef,
    barsRef: allDataRef,
    chartData: layerBars,
    chartKey: layerChartKey,
    symbol,
    interval,
    theme,
    enabled: isCustom,
    explainEnabled: !chartComments.mode,
    defaultView,
    loading,
  });

  useImperativeHandle(ref, () => ({
    captureChart: async () => {
      // Use native takeScreenshot for main chart download
      if (chartRef.current) {
        try {
          const canvas = chartRef.current.takeScreenshot();
          if (canvas) {
            return new Promise((resolve) => {
              canvas.toBlob((blob) => resolve(blob), 'image/png');
            });
          }
        } catch (err) {
          console.warn('Native takeScreenshot failed, falling back to html2canvas:', err);
        }
      }
      // Fallback to html2canvas (temporarily reveal if hidden)
      if (!chartContainerRef.current) return null;
      return revealForCapture(async () => {
        try {
          const canvas = await html2canvas(chartContainerRef.current!, {
            backgroundColor: ct.bg,
            scale: 2,
            logging: false,
          });
          return new Promise((resolve) => {
            canvas.toBlob((blob) => resolve(blob), 'image/png');
          });
        } catch (err) {
          console.error('Chart capture failed:', err);
          return null;
        }
      });
    },
    captureChartAsDataUrl: async () => {
      // html2canvas can't read lightweight-charts canvas pixels; the native
      // screenshot covers every pane (price + RSI) in one image.
      try {
        const canvas = chartRef.current?.takeScreenshot();
        if (!canvas) return null;
        return canvas.toDataURL('image/jpeg', 0.85);
      } catch (err) {
        console.error('Chart capture failed:', err);
        return null;
      }
    },
    getViewForContext: chartLayers.handle.getView,
    frameLayer: chartLayers.handle.frameLayer,
    showTimeRange: chartLayers.handle.showTimeRange,
    getChartMetadata: () => {
      const data = allDataRef.current;
      if (!data || data.length === 0) return null;

      const firstTime = data[0].time;
      const lastTime = data[data.length - 1].time;
      // Chart timestamps are already ET-shifted, so UTC interpretation gives the ET date
      const formatDate = (ts: number) => new Date(ts * 1000).toISOString().split('T')[0];

      const enabledMAs = enabledMaPeriodsRef.current;
      const maInfo = enabledMAs
        .filter((p) => maValues[p] != null)
        .map((p) => `MA${p}: ${maValues[p]}`);

      const lastCandle = data[data.length - 1];

      return {
        chartMode: effectiveChartMode === 'tradingview' ? 'Advanced (TradingView)' : showBaseline ? 'Baseline' :
          [priceStyle.candle ?? 'standard', ...(priceStyle.volumeOverlays ?? [])].join(' · '),
        dateRange: { from: formatDate(firstTime), to: formatDate(lastTime) },
        dataPoints: data.length,
        enabledMAs,
        maValues: Object.fromEntries(
          enabledMAs.filter((p) => maValues[p] != null).map((p) => [p, maValues[p]])
        ),
        maDescription: maInfo.length > 0 ? maInfo.join(', ') : null,
        rsiPeriod: rsiPeriodRef.current,
        rsiValue: showRsi ? rsiValue : null,
        lastCandle: {
          open: lastCandle.open,
          high: lastCandle.high,
          low: lastCandle.low,
          close: lastCandle.close,
          volume: lastCandle.volume,
        },
        annotationsVisible,
        overlayVisibility,
        priceScaleMode,
      };
    },
  }));

  // --- Effect 4: Re-run updateSeriesData when MA/RSI config changes ---
  useEffect(() => {
    if (allDataRef.current.length > 0) {
      updateSeriesData(allDataRef.current);
    }
  }, [chart, enabledMaPeriods, activeRsiPeriod, updateSeriesData]);

  useEffect(() => {
    if (!loading && enabledMaPeriods.length) void loadOlder('ma');
  }, [enabledMaPeriods, loadOlder, loading]);

  // --- Default view: auto-fit barSpacing + latest bar centered ---
  const applyDefaultView = useCallback(() => {
    if (!chartRef.current) return;
    const ts = chartRef.current.timeScale();
    const profiles = priceStyleRef.current.candle === 'volume-profile';
    const target = profiles ? PROFILE_SPACING : TARGET_BAR_SPACING[intervalRef.current] || 8;
    ts.applyOptions({ barSpacing: target });
    const dataLen = allDataRef.current.length;
    if (dataLen === 0) { ts.scrollToRealTime(); return; }
    const chartWidth = chartRef.current.options().width || chartContainerRef.current?.clientWidth || 800;
    ts.setVisibleLogicalRange(defaultBarsView({
      defaultView: profiles ? 'fill' : defaultViewRef.current, chartWidth, barSpacing: target, dataLen,
    }));
  }, []);

  // Fit the visible window to a bottom-bar range preset: from the preset's
  // left edge (venue-date arithmetic on chart times) to just past the last
  // bar. 'All' fits the whole series. Clamps to available history.
  const applyRangeView = useCallback((rangeKey: string) => {
    if (!chartRef.current) return;
    const data = allDataRef.current;
    if (data.length === 0) return;
    const ts = chartRef.current.timeScale();
    const start = rangeStartChartSec(rangeKey, data[data.length - 1].time);
    if (start == null) { ts.fitContent(); return; }
    const firstIdx = data.findIndex((b) => b.time >= start);
    ts.setVisibleLogicalRange({
      from: Math.max(firstIdx, 0) - 0.5,
      to: data.length + 1.5, // small future gutter, TradingView-style
    });
  }, []);

  const handleRangeSelect = useCallback((preset: RangePreset) => {
    const target = preset.interval === '4hour' && !supports4hInterval
      ? (preset.fallback ?? '1day')
      : preset.interval;
    setActiveRange(preset.key);
    if (target === intervalRef.current) {
      applyRangeView(preset.key);
      return;
    }
    // The interval switch re-runs the load effect; its success path consumes
    // the pending preset instead of applying the default view.
    pendingRangeRef.current = preset.key;
    onIntervalChange?.(target);
  }, [supports4hInterval, onIntervalChange, applyRangeView]);

  // --- Tool button handlers ---
  const handleZoomIn = useCallback(() => {
    if (!chartRef.current) return;
    const ts = chartRef.current.timeScale();
    const current = ts.options().barSpacing;
    ts.applyOptions({ barSpacing: Math.min(current * 1.5, 50) });
  }, []);

  const handleZoomOut = useCallback(() => {
    if (!chartRef.current) return;
    const ts = chartRef.current.timeScale();
    const current = ts.options().barSpacing;
    ts.applyOptions({ barSpacing: Math.max(current / 1.5, 1) });
  }, []);

  const profile = useCandleProfiles(chartRef, displayRef, chartDataForHooks, symbol, interval,
    isCustom && !showBaseline && preferredStyle.candle === 'volume-profile', chart);
  const profileMode = preferredStyle.candle === 'volume-profile' && interval !== '1min';
  const previousProfile = useRef(profileMode);
  useEffect(() => {
    if (previousProfile.current !== profileMode && !activeRange) applyDefaultView();
    previousProfile.current = profileMode;
  }, [profileMode, activeRange, applyDefaultView]);

  const handleScrollToRealTime = useCallback(() => applyDefaultView(), [applyDefaultView]);

  const handleAutoNormalize = useCallback(() => {
    if (!chartRef.current) return;
    const ts = chartRef.current.timeScale();
    // Reset zoom to comfortable bar size, keeping current scroll position
    ts.applyOptions({ barSpacing: priceStyleRef.current.candle === 'volume-profile' ? PROFILE_SPACING : TARGET_BAR_SPACING[intervalRef.current] || 8 });
  }, []);

  const handleFitAll = useCallback(() => {
    if (chartRef.current) chartRef.current.timeScale().fitContent();
  }, []);

  const handleToggleAnnotations = useCallback(() => {
    setAnnotationsVisible((prev) => !prev);
  }, []);

  const handleToggleOverlay = useCallback((key: string) => {
    setOverlayVisibility((prev) => ({ ...prev, [key]: !prev[key] }));
  }, []);

  const handleTogglePriceScale = useCallback((mode: number) => {
    setPriceScaleMode((prev) => prev === mode ? PriceScaleMode.Normal : mode);
  }, []);

  const isTV = effectiveChartMode === 'tradingview';
  const intervalsCollapsed = toolbarLevel >= 5;

  // One pick path for the inline buttons and the collapsed dropdown, so the
  // 4H guard cannot hold in one layout and not the other.
  const isIntervalDisabled = (key: string) => key === '4hour' && !supports4hInterval;
  const pickInterval = (key: string) => {
    if (isIntervalDisabled(key)) {
      setDisabledTooltip(t('marketView:chart.fourHourNeedsProvider'));
      if (disabledTooltipTimer.current) clearTimeout(disabledTooltipTimer.current);
      disabledTooltipTimer.current = setTimeout(() => setDisabledTooltip(null), 2000);
      return;
    }
    setActiveRange(null); pendingRangeRef.current = null;
    onIntervalChange?.(key);
    setOpenMenu(null);
  };

  // --- Toolbar render helpers (shared between wide & compact layouts) ---

  const renderIndicatorsContent = () => (
    <>
      <div className="dropdown-section">
        <button type="button" className="indicator-toggles-label indicator-visibility tap-target"
          title={showMa ? t('marketView:chart.hideMa') : t('marketView:chart.showMa')}
          aria-label={t('marketView:chart.movingAverages')} aria-pressed={showMa} onClick={toggleMaGroup}>
          {showMa ? <Eye size={14} /> : <EyeOff size={14} />} MA
        </button>
        <div className="indicator-toggles">
          {MA_CONFIGS.map(({ period, color }) => (
            <button
              key={period}
              type="button"
              className={`indicator-toggle-btn${enabledMaPeriods.includes(period) ? ' indicator-toggle-active' : ''}`}
              style={enabledMaPeriods.includes(period) ? { color, borderColor: color } : undefined}
              aria-label={`MA${period}`}
              aria-pressed={enabledMaPeriods.includes(period)}
              onClick={() => handleToggleMa(period)}
            >
              {period}
            </button>
          ))}
        </div>
      </div>
      <div className="dropdown-section">
        <button type="button" className="indicator-toggles-label indicator-visibility tap-target"
          title={showRsi ? t('marketView:chart.hideRsi') : t('marketView:chart.showRsi')}
          aria-pressed={showRsi} onClick={() => setShowRsi(!showRsi)}>
          {showRsi ? <Eye size={14} /> : <EyeOff size={14} />} RSI
        </button>
        <div className="indicator-toggles">
          {RSI_PERIODS.map((p) => (
            <button
              key={p}
              type="button"
              className={`indicator-toggle-btn${activeRsiPeriod === p ? ' indicator-toggle-active' : ''}`}
              style={activeRsiPeriod === p ? { color: 'var(--color-accent-primary)', borderColor: 'var(--color-accent-primary)' } : undefined}
              aria-label={`RSI (${p})`}
              aria-pressed={activeRsiPeriod === p}
              onClick={() => { setRsiPeriod(p); setShowRsi(true); }}
            >
              {p}
            </button>
          ))}
        </div>
      </div>
      <div className="dropdown-section">
        <span className="indicator-toggles-label">{t('marketView:chart.overlay')}</span>
        <div className="indicator-toggles">
          {Object.entries(OVERLAY_LABELS).map(([key, label]) => (
            <button
              key={key}
              type="button"
              className={`indicator-toggle-btn${overlayVisibility[key] ? ' indicator-toggle-active' : ''}`}
              style={overlayVisibility[key] ? { color: OVERLAY_COLORS[key], borderColor: OVERLAY_COLORS[key] } : undefined}
              onClick={() => handleToggleOverlay(key)}
            >
              {label}
            </button>
          ))}
        </div>
      </div>
    </>
  );

  const renderToolsContent = () => (
    <>
      <button
        type="button"
        className={`chart-tool-btn${priceScaleMode === PriceScaleMode.Percentage ? ' chart-tool-btn-active' : ''}`}
        onClick={() => handleTogglePriceScale(PriceScaleMode.Percentage)}
        title={t('marketView:chart.toolPercentScale')}
      >
        %
      </button>
      <button
        type="button"
        className={`chart-tool-btn${magnetMode ? ' chart-tool-btn-active' : ''}`}
        onClick={() => setMagnetMode((v) => !v)}
        title={t('marketView:chart.toolMagnet')}
      >
        M
      </button>
      <button
        type="button"
        className={`chart-tool-btn${showBaseline ? ' chart-tool-btn-active' : ''}`}
        onClick={() => setShowBaseline((v) => !v)}
        title={t('marketView:chart.toolBaseline')}
      >
        B
      </button>
      <button
        type="button"
        className={`chart-tool-btn${annotationsVisible ? ' chart-tool-btn-active' : ''}`}
        onClick={handleToggleAnnotations}
        title={t('marketView:chart.toolAnnotations')}
      >
        T
      </button>
    </>
  );


  // Light / Advanced (custom vs TradingView) mode toggle. Inline by default;
  // tucked into the overflow menu at the narrowest tier (phone widths).
  const renderModeButtons = () => (
    <div className="interval-selector">
      <button
        type="button"
        data-bracket="chip"
        className={`interval-btn open-style:control-voice${!isTV ? ' interval-btn-active' : ''}`}
        onClick={() => { setChartMode('custom'); setOpenMenu(null); }}
      >
        {t('marketView:chart.light')}
      </button>
      <button
        type="button"
        data-bracket="chip"
        className={`interval-btn open-style:control-voice${isTV ? ' interval-btn-active' : ''}`}
        onClick={() => { setChartMode('tradingview'); setOpenMenu(null); }}
      >
        {t('marketView:chart.advanced')}
      </button>
    </div>
  );

  const indicatorTrigger = useRef<HTMLButtonElement>(null);
  function indicatorReadout(name: string, value: string, color: string, hide: () => void) {
    const title = t('marketView:chart.hideIndicator', { name });
    return (
      <button key={name} type="button" className="indicator-item tap-target" title={title} aria-label={`${title}: ${value}`}
        onClick={({ currentTarget }) => {
          if (document.activeElement === currentTarget) {
            const next = currentTarget.nextElementSibling ?? currentTarget.previousElementSibling;
            (next instanceof HTMLButtonElement ? next : indicatorTrigger.current)?.focus();
          }
          hide();
        }}>
        <span className="indicator-color" style={{ color }}><EyeOff size={12} /></span>
        {name}: {value}
      </button>
    );
  }

  const hasIndicators = showRsi || showMa;
  const renderIndicatorReadouts = () => (
    <>
      {MA_CONFIGS.filter(({ period }) => enabledMaPeriods.includes(period)).map(({ period, color, label }) =>
        indicatorReadout(label, maValues[period] ?? '\u2014', color, () => handleToggleMa(period))
      )}
      {showRsi && indicatorReadout(rsiName, rsiValue ?? '\u2014', 'var(--color-accent-primary)', () => setShowRsi(false))}
    </>
  );

  const renderViewButtons = () => (
    <>
      <button
        type="button"
        className={`chart-tool-btn${priceScaleMode === PriceScaleMode.Logarithmic ? ' chart-tool-btn-active' : ''}`}
        onClick={() => handleTogglePriceScale(PriceScaleMode.Logarithmic)}
        title={t('marketView:chart.toolLogScale')}
      >
        {t('marketView:chart.log')}
      </button>
      <button type="button" className="chart-tool-btn" onClick={handleZoomIn} title={t('marketView:chart.toolZoomIn')}><Plus size={14} /></button>
      <button type="button" className="chart-tool-btn" onClick={handleZoomOut} title={t('marketView:chart.toolZoomOut')}><Minus size={14} /></button>
      <button type="button" className="chart-tool-btn" onClick={handleAutoNormalize} title={t('marketView:chart.toolAutoFit')}><Maximize2 size={14} /></button>
      <button type="button" className="chart-tool-btn" onClick={handleFitAll} title={t('marketView:chart.toolFitAll')}><Minimize2 size={14} /></button>
      <button type="button" className="chart-tool-btn" onClick={handleScrollToRealTime} title={t('marketView:chart.toolScrollLatest')}><RotateCcw size={14} /></button>
    </>
  );

  return (
    <div
      className={cn(
        'market-chart-container',
        toolbarLevel >= 1 && 'chart--c1',
        toolbarLevel >= 2 && 'chart--c2',
        toolbarLevel >= 3 && 'chart--c3',
        toolbarLevel >= 4 && 'chart--c4',
        toolbarLevel >= 5 && 'chart--c5',
        !!toolbarLead && 'chart--with-lead',
      )}
      ref={rootRef}
    >
      {/* ---- Toolbar: intervals, indicator dropdown, values, tools dropdown, mode switcher ---- */}
      <div className="chart-tools rule-b">
        {/* The lead is a sibling of the two groups, not inside the left one,
            so the row wraps on the groups' own widths and the lead takes
            whatever is left, down to nothing; see `.chart-toolbar-lead`. */}
        {toolbarLead && <div className="chart-toolbar-lead" ref={toolbarLeadRef}>{toolbarLead}</div>}
        <div className="chart-tools-left">
          <div className="interval-selector interval-selector--intervals">
            {!intervalsCollapsed && INTERVALS.filter(({ key }) => PRIMARY_INTERVAL_KEYS.has(key)).map(({ key, label }) => {
              const isDisabled = isIntervalDisabled(key);
              return (
              <div key={key} style={{ position: 'relative', display: 'inline-flex' }}>
                <button
                  type="button"
                  data-bracket="chip"
                  className={`interval-btn open-style:control-voice${interval === key ? ' interval-btn-active' : ''}${isDisabled ? ' interval-btn-disabled' : ''}`}
                  onClick={() => pickInterval(key)}
                >
                  {label}
                </button>
                {isDisabled && disabledTooltip && (
                  <div className="interval-disabled-tooltip">{disabledTooltip}</div>
                )}
              </div>
              );
            })}
            {/* "More" dropdown for secondary intervals; at the tightest tier
                it is the whole picker and reads the current interval. */}
            <div className="toolbar-dropdown" ref={openMenu === 'intervals' ? openMenuRef : undefined} style={{ display: 'inline-flex' }}>
              <button
                type="button"
                data-bracket="chip"
                className={`interval-btn open-style:control-voice${(intervalsCollapsed || !PRIMARY_INTERVAL_KEYS.has(interval) || openMenu === 'intervals') ? ' interval-btn-active' : ''}`}
                onClick={() => toggleMenu('intervals')}
              >
                {intervalsCollapsed || !PRIMARY_INTERVAL_KEYS.has(interval)
                  ? INTERVALS.find(({ key }) => key === interval)?.label
                  : t('marketView:chart.more')}
                <ChevronDown size={10} style={{ marginLeft: 2, opacity: 0.6 }} />
              </button>
              {openMenu === 'intervals' && (
                <div className="toolbar-dropdown-panel interval-dropdown-panel">
                  {INTERVALS.filter(({ key }) => intervalsCollapsed || !PRIMARY_INTERVAL_KEYS.has(key)).map(({ key, label }) => {
                    const isDisabled = isIntervalDisabled(key);
                    return (
                    <div key={key} style={{ position: 'relative', display: 'flex' }}>
                      <button
                        type="button"
                        className={`interval-dropdown-item${interval === key ? ' interval-dropdown-item-active' : ''}${isDisabled ? ' interval-btn-disabled' : ''}`}
                        onClick={() => pickInterval(key)}
                      >
                        {label}
                      </button>
                      {isDisabled && disabledTooltip && (
                        <div className="interval-disabled-tooltip">{disabledTooltip}</div>
                      )}
                    </div>
                    );
                  })}
                </div>
              )}
            </div>
          </div>
          {!isTV && (
            <>
              <PriceStylePicker style={preferredStyle} allowProfile={interval !== '1min'} onChange={next => {
                setShowBaseline(false);
                setPriceStyle(next);
                savePref('priceStyle', next);
              }} />
              {/* Indicators dropdown — inline until tier 3, then into the menu */}
              <div className="toolbar-dropdown toolbar-item--indicators" ref={openMenu === 'indicators' ? openMenuRef : undefined}>
                <button
                  type="button"
                  className={`chart-tool-btn${openMenu === 'indicators' ? ' chart-tool-btn-active' : ''}`}
                  ref={toolbarLevel < 3 ? indicatorTrigger : undefined}
                  onClick={() => toggleMenu('indicators')}
                  title={t('marketView:chart.indicators')}
                >
                  <SlidersHorizontal size={14} />
                </button>
                {openMenu === 'indicators' && (
                  <div className="toolbar-dropdown-panel">
                    {renderIndicatorsContent()}
                  </div>
                )}
              </div>
              {/* Indicator shortcuts drop first (tier 1).
                  Beside a host's subrow they ride that row instead. */}
              {!toolbarSubrow && hasIndicators && (
                <div className="chart-indicators toolbar-item--values">
                  {renderIndicatorReadouts()}
                </div>
              )}
            </>
          )}
        </div>
        <div className="chart-tools-right">
          {!isTV && (
            <>
              {/* Comments on the Light chart, inline at every width, as the
                  other viewers keep their comment mode one click away. */}
              {chartComments.tools}
              {/* Tools dropdown — inline until tier 3, then into the menu */}
              <div className="toolbar-dropdown toolbar-item--tools" ref={openMenu === 'tools' ? openMenuRef : undefined}>
                <button
                  type="button"
                  className={`chart-tool-btn${openMenu === 'tools' ? ' chart-tool-btn-active' : ''}`}
                  onClick={() => toggleMenu('tools')}
                  title={t('marketView:chart.chartTools')}
                >
                  <Settings2 size={14} />
                </button>
                {openMenu === 'tools' && (
                  <div className="toolbar-dropdown-panel toolbar-dropdown-panel--right">
                    <div className="dropdown-tool-grid">
                      {renderToolsContent()}
                    </div>
                  </div>
                )}
              </div>
              {/* Zoom, fit, navigation (scale/view tools) — inline until tier 2 */}
              <div className="chart-tool-buttons toolbar-item--view">
                {renderViewButtons()}
              </div>
              {/* Overflow menu — appears once anything actionable collapses
                  (tier 2+). Holds only what's been pulled off the row: View at
                  tier 2; + Indicators + Tools at tier 3; + Mode at tier 4. */}
              {toolbarLevel >= 2 && (
                <div className="toolbar-dropdown toolbar-item--menu" ref={openMenu === 'view' ? openMenuRef : undefined}>
                  <button
                    type="button"
                    className={`chart-tool-btn${openMenu === 'view' ? ' chart-tool-btn-active' : ''}`}
                    ref={toolbarLevel >= 3 ? indicatorTrigger : undefined}
                    onClick={() => toggleMenu('view')}
                    title={t('marketView:chart.chartSettings')}
                  >
                    <Menu size={14} />
                  </button>
                  {openMenu === 'view' && (
                    <div className="toolbar-dropdown-panel toolbar-dropdown-panel--right compact-menu-panel">
                      {toolbarLevel >= 4 && showModeSwitch && (
                        <>
                          {/* Mode section */}
                          <div className="compact-menu-section-label">{t('marketView:chart.modeLabel')}</div>
                          {renderModeButtons()}
                          <div className="compact-menu-divider" />
                        </>
                      )}
                      {toolbarLevel >= 3 && (
                        <>
                          {/* Indicators section */}
                          <div className="compact-menu-section-label">{t('marketView:chart.indicators')}</div>
                          {renderIndicatorsContent()}
                          {/* Tools section */}
                          <div className="compact-menu-divider" />
                          <div className="compact-menu-section-label">{t('marketView:chart.tools')}</div>
                          <div className="dropdown-tool-grid">
                            {renderToolsContent()}
                          </div>
                          <div className="compact-menu-divider" />
                        </>
                      )}
                      {/* View section */}
                      <div className="compact-menu-section-label">{t('marketView:chart.view')}</div>
                      <div className="dropdown-tool-grid compact-menu-view-grid">
                        {renderViewButtons()}
                      </div>
                    </div>
                  )}
                </div>
              )}
            </>
          )}
          {/* Mode switch. Hidden entirely on mobile — phones only ever show the
              Light chart. On desktop, Light (custom) mode tucks it into the
              overflow menu at tier 4 to save room; Advanced (TV) mode keeps it
              inline so the required TV attribution is never hidden. */}
          {showModeSwitch && (
            <div className={`chart-mode-switcher${!isTV ? ' toolbar-item--mode' : ''}`}>
              {/* TV embed-terms attribution. Sibling of the pill so the pill's
                  own background stays symmetric. Only shown when Advanced is
                  active — anchors the attribution to the mode that actually
                  renders TV content. */}
              {isTV && <TradingViewAttribution />}
              {renderModeButtons()}
            </div>
          )}
          {toolbarTrail && <div className="chart-toolbar-trail" ref={toolbarTrailRef}>{toolbarTrail}</div>}
        </div>
      </div>
      {/* The host's figures, then the indicator readouts, which have room
          here at every width the toolbar would have shed them at. */}
      {toolbarSubrow && (
        <div className="chart-subrow rule-b">
          {toolbarSubrow}
          {!isTV && hasIndicators && <div className="chart-indicators chart-subrow-readouts">{renderIndicatorReadouts()}</div>}
        </div>
      )}

      {/* ---- Charts area: shared flex container for both modes ---- */}
      <div style={{ flex: 1, position: 'relative', minHeight: 0, display: 'flex', flexDirection: 'column' }}>
        {/* Light chart: always in DOM with layout preserved for screenshot capture.
            When Advanced is active, positioned absolutely behind TV widget (invisible). */}
        <div
          ref={lightWrapperRef}
          className={isTV ? 'light-chart-hidden' : 'light-chart-visible'}
        >
          <div
            className="charts-container chart-wheel-capture"
            onWheel={(e) => e.stopPropagation()}
            role="region"
            aria-label={t('marketView:chart.chartAria')}
          >
            <div
              ref={chartContainerRef}
              className="chart-wrapper"
            >
              {profile && <span className="ha-caption" data-profile={profile.status}>{profile.label}</span>}
              {priceStyle.candle === 'heikin-ashi' && !showBaseline && (
                <span className="ha-caption">{t('marketView:priceStyle.actual')}</span>
              )}
              <CrosshairTooltipLayer
                store={tooltipStore}
                containerRef={chartContainerRef}
                currency={displayCurrency.code ?? undefined}
                decimals={displayCurrency.decimals}
                suppressed={chartLayers.cardOpen}
              />
              {chartLayers.ui}
              {chartComments.layer({
                chart,
                seriesRef: candlestickSeriesRef,
                content: chart ? chartContainerRef.current : null,
                drawing: layerDrawing,
                interval,
              })}
              {scrollLoading && (
                <div className="chart-scroll-loading">
                  <Loader size={16} label={t('marketView:chart.loadingHistory')} style={{ color: 'var(--color-text-secondary)' }} />
                </div>
              )}
            </div>
          </div>
          {loading && (
            <div className="chart-loading">
              <TextShimmer
                as="div"
                className="font-medium [--base-color:var(--Labels-Secondary)] [--base-gradient-color:var(--color-text-primary)]"
                duration={1.5}
              >
                {t('marketView:chart.loadingData')}
              </TextShimmer>
            </div>
          )}
          {error && (
            <div className="chart-error">
              <div className="chart-error-title">{t('marketView:chart.errorTitle')}</div>
              <div>{t(CHART_ERROR_COPY[error])}</div>
            </div>
          )}

          {/* ---- Bottom bar: viewing-window presets + venue clock (TradingView-style) ---- */}
          <div className="chart-bottom-bar rule-t">
            <div className="chart-range-selector clips-focus-ring">
              {RANGE_PRESETS.map((preset) => (
                <button
                  key={preset.key}
                  type="button"
                  className={`range-btn${activeRange === preset.key ? ' range-btn-active' : ''}`}
                  onClick={() => handleRangeSelect(preset)}
                >
                  {preset.key}
                </button>
              ))}
            </div>
            <VenueClock tz={timezoneForSymbol(symbol)} />
          </div>
        </div>

        {/* TradingView Advanced Chart (only mounted when active) */}
        {isTV && (
          <div className="charts-container" style={{ flex: 1, minHeight: 0 }}>
            <TradingViewWidget symbol={symbol} interval={interval} />
          </div>
        )}
      </div>
    </div>
  );
});

export default MarketChart;
