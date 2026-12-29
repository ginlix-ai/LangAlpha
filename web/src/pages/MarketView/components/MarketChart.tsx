import { useCandleProfiles } from '@/packs/finance/marketLayouts/useCandleProfiles';
import { PROFILE_SPACING } from '@/packs/finance/marketLayouts/candleProfiles';
import React, { useEffect, useEffectEvent, useMemo, useRef, useState, useImperativeHandle, useCallback, useLayoutEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { createChart, createTextWatermark, ColorType, CrosshairMode, PriceScaleMode, LineType, LineStyle, AreaSeries, BaselineSeries, LineSeries } from 'lightweight-charts';
import { createPricePane } from '@/packs/finance/marketLayouts/pricePane';
import { type PriceDisplay, displayStyle, pricePaint } from '@/packs/finance/marketLayouts/priceDisplay';
import { PriceStylePicker } from '@/packs/finance/marketLayouts/PriceStylePicker';
import * as z from 'zod/mini';
import { candleTypes, volumeTypes, type PriceStyle } from '@/packs/finance/marketLayouts/model.mjs';
import { removeChartAfterCleanups } from '@/packs/finance/chartTeardown';
import type { CandlestickData, HistogramData, IChartApi, IPaneApi, ITextWatermarkPluginApi, LogicalRange, MouseEventParams, Time, UTCTimestamp } from 'lightweight-charts';
import html2canvas from 'html2canvas';
import './MarketChart.css';
import {
  defaultBarsView,
  type DefaultBarsView,
  fetchInitialBars,
} from '../utils/chartDataLoaders';
import { dailyCandle, dailySource, type DailySource } from '@/lib/bars/dailyCandle';
import { chartPriceFormat, deriveMarketSession, onUTCTradeCalendar, useChartLocalization, useCurrencyDisplay, useLiveBars } from '@/lib/bars';
import { isIndexFamilySpelling, timezoneForSymbol } from '@/lib/bars/exchanges';
import { RANGE_PRESETS, rangeStartChartSec } from '@/lib/bars/rangePresets';
import type { RangePreset } from '@/lib/bars/rangePresets';
import { cn } from '@/lib/utils';
import VenueClock from './VenueClock';
import { useQuote } from '@/lib/quotes';
import { ChartIndicators, formatAverages } from '../utils/chartIndicators';
import { IndicatorReadouts } from './IndicatorReadouts';
import {
  useChartTheme,
  INTERVALS, PRIMARY_INTERVAL_KEYS,
  MA_CONFIGS, DEFAULT_ENABLED_MA, RSI_PERIODS, TARGET_BAR_SPACING,
  WS_FOLD_INTERVALS,
  OVERLAY_COLORS, OVERLAY_LABELS,
  EXTENDED_HOURS_INTERVALS, getExtendedHoursType, computeExtendedHoursRegions,
  CLOSE_LINE_COLOR, extBgColors,
  isUSEquity,
} from '../utils/chartConstants';
import type { ChartThemeColors } from '../utils/chartConstants';
import { ExtendedHoursBgPrimitive } from '../utils/extendedHoursBg';
import { PRICE_LINE_RESET, sessionPresentation } from '../utils/sessionPresentation';
import { PaneLabelPrimitive } from '../utils/paneLabelPrimitive';
import { selectToolbarTier, type ToolbarTier } from '../utils/toolbarTiers';
import { useTheme } from '@/contexts/ThemeContext';
import { HistoryStart } from '@/packs/finance/marketLayouts/HistoryStart';
import { watchChartHistory, type HistoryStatus } from '../utils/watchChartHistory';
import { fullHistoryView, setHistoryPadding, shortHistoryView } from '@/packs/finance/marketLayouts/shortHistory';
import { HistoryLoading } from '@/packs/finance/marketLayouts/HistoryLoading';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { CrosshairTooltipLayer, type CrosshairTooltipState } from './CrosshairTooltip';
import { ChartReplayViewContext, ReplayShapeMeasure, type ChartReplayViewStore } from '@/packs/finance/replay/chartReplayView';
import { createValueStore, type ValueStore } from '@/lib/valueStore';
import TradingViewWidget from './TradingViewWidget';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { useLatestRef } from '@/hooks/useLatestRef';
import { TradingViewAttribution } from '@/pages/Dashboard/widgets/framework/TradingViewAttribution';
import { useChartAnnotations } from '../hooks/useChartAnnotations';
import { useChartOverlays } from '../hooks/useChartOverlays';
import { useChartLayerDrawing, useChartLayerIntegration } from '../hooks/useChartLayerIntegration';
import type { ChartSettings, SingleChartView } from '../types/chartView';
import type { LayerFrameReporter } from '../utils/chartLayer/layerReport';
import { chartIdFor, chartKeyFor } from '@/lib/bars/chartId';
import type { ChartCommentsHost } from '@/packs/finance/chartComments/ChartComments';
import { useChartComments } from '../hooks/useChartComments';
import { Eye, EyeOff, SlidersHorizontal, Settings2, Maximize2, Minimize2, ChevronDown, Plus, Minus, RotateCcw, Menu } from 'lucide-react';

import { loadPref, loadRsiPref, savePref } from '../utils/prefs';
import { SCALE_NAMES } from '../utils/chartSettings';
import { useSavePref } from '../hooks/useSavePref';
import { describeChart } from '../utils/describeChart';
import { secondsToLayerTime } from '../utils/chartLayer/timeGrid';
import { captureChart as captureElement, listenForCapture, type ChartCapture } from '@/packs/finance/chartCapture/captureChart';
import { randomUUID } from '@/lib/randomUUID';
import { useStableHandler } from '@/hooks/useStableHandler';
import type { Freshness, SnapshotData } from '@/types/market';
import type { BarData } from '../hooks/useMarketDataWS';
import { useOnClickOutside } from '@/hooks/useOnClickOutside';
import type { ChartBar as ChartDataBar } from '@/lib/bars/marketProtocol';
import { useIsMobile } from '@/hooks/useIsMobile';
import { restoreAxes, type FixedAxis } from '@/packs/finance/replay/ReplaySession';
import { useChartReplay, type ReplayRequest } from '@/packs/finance/replay/useChartReplay';
import { replayBaseline } from '@/packs/finance/replay/replayQuote';

const MAX_BAR_SPACING = 50;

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
  /** Offer the switch to the TradingView chart, to a user who turned it on in
   *  Experiments (`tradingview_chart`). Off keeps to our own chart. */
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
  /**
   * Replay an account on the chart (`ReplayFeed`), from a host that loads one.
   * Without it the toolbar still offers a plain bar replay.
   */
  replay?: ReplayRequest | null;
  /**
   * Where the chart keeps what a replay shows in place of the live quote
   * (`ChartReplayView`, null while live), for a host that shows the quote
   * outside the chart's toolbar or reads it at capture: it provides the same
   * store (`ChartReplayViewContext`) around that header. Keep its identity
   * stable. The chart's own slots read it either way.
   */
  replayView?: ChartReplayViewStore | null;
  /**
   * The host shows the chart. A host that keeps it mounted out of sight (a
   * chat behind another) passes false: a replay there pauses and leaves the
   * keyboard to the chart in front.
   */
  active?: boolean;
  /** Drawn among a page's own content (`PackTabEmbed`), whose keys a replay leaves alone unless the reader is on the chart. */
  embedded?: boolean;
}

export interface ChartSnapshot extends ChartCapture {
  /** The id its chart view carries. */
  view?: string;
  /** The first and last date on screen with a bar, as the chart view writes them; none in TradingView mode. */
  span?: { from: string; to: string };
}

export interface MarketChartHandle {
  captureChart: () => Promise<Blob | null>;
  /**
   * The chart as it is on screen, with what the page draws over it. `also` adds
   * lines to its report, read at the instant of the picture as the rest is.
   * Null while it holds no bars; rejects where it cannot be drawn.
   */
  snapshot: (also?: () => string[]) => Promise<ChartSnapshot | null>;
  /**
   * What the chart shows right now, as the chart view a chat message carries
   * (`chart_views`). Null in TradingView mode, before bars load, and
   * while the chart has no size.
   */
  getViewForContext: () => SingleChartView | null;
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

// Whitespace keeps the candle on the time scale without inventing a zero
// for the crosshair. The same rule applies on refresh and theme changes.
function volumePoints(data: ChartDataBar[], colors: ChartThemeColors, extended: boolean) {
  return data.map((bar, i) => {
    const time = bar.time as UTCTimestamp;
    const { volume } = bar;
    if (volume == null) return { time };
    const up = i > 0 && bar.close >= data[i - 1].close;
    const color = extended && getExtendedHoursType(time)
      ? (up ? colors.extVolumeUp : colors.extVolumeDown)
      : (up ? colors.volumeUp : colors.volumeDown);
    return { time, value: volume, color };
  });
}

// A drag on a price axis, or a jump to a chart comment off the bars, fixes
// that axis's range until something asks for a fit again. A fresh load and
// every button that frames the chart are such requests, so each pane's
// prices refit to the new view.
function autoScalePrices(chart: IChartApi | null, except: readonly IPaneApi<Time>[] = []) {
  chart?.panes().forEach((pane, i) => {
    if (!except.includes(pane)) chart.priceScale('right', i).applyOptions({ autoScale: true });
  });
}

const scrollWidthOf = (el: HTMLElement): number => el.scrollWidth;

type ExtRegions = ReturnType<typeof computeExtendedHoursRegions>;

/** The regions of `bars[0..end)`: those of the whole tape cut at its head, which is what the prefix would give. */
function regionsUpTo(all: ExtRegions, bars: readonly ChartDataBar[], end: number): ExtRegions {
  const t = bars[end - 1].time;
  const out: ExtRegions = [];
  for (const r of all) {
    if (r.start > t) break;
    out.push(r.end > t ? { ...r, end: t } : r);
  }
  return out;
}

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
  modeSwitcher = false,
  onLayerFrame,
  toolbarLead,
  toolbarLeadKey,
  measureToolbarLead = scrollWidthOf,
  toolbarTrail,
  toolbarSubrow,
  replay: replayRequest,
  replayView,
  active = true,
  embedded = false,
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
  const [indicators] = useState(() => new ChartIndicators());
  // TODO: type properly — lightweight-charts series types are complex generics
  const candlestickSeriesRef = useRef<any>(null);
  const volumeSeriesRef = useRef<ReturnType<typeof createPricePane>['volume'] | null>(null);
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
  // A ref, so a language switch does not rebuild the data callbacks and refetch the bars.
  const tRef = useLatestRef(t);

  const [loading, setLoading] = useState<boolean>(true);
  const [historyPosition] = useState(() => createValueStore<number | null>(null));
  const [historyStatus, setHistoryStatus] = useState<HistoryStatus>('idle');
  const history = useRef<ReturnType<typeof watchChartHistory> | null>(null);
  const [error, setError] = useState<keyof typeof CHART_ERROR_COPY | null>(null);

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
  const [rsi, setRsi] = useState(loadRsiPref);
  const showRsi = rsi.shown;
  const enabledMaPeriods = showMa ? maPeriods : NO_MAS;
  const activeRsiPeriod = showRsi ? rsi.period : null;

  // Chart mode: 'custom' (our lightweight-charts) or 'tradingview' (full TV widget) (persisted)
  const [chartMode, setChartMode] = useState<string>(() => loadPref('chartMode', 'custom'));
  // The TradingView embed is opt-in, and never offered on phones.
  // `effectiveChartMode` is what every behavioural consumer reads, so our chart
  // stays fully live wherever the switch is absent, while the raw `chartMode`
  // pref is kept for where it is offered.
  const isMobile = useIsMobile();
  const offersModes = !isMobile && modeSwitcher;
  const showModeSwitch = useFeatureEnabled('tradingview_chart', offersModes) && offersModes;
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
  const priceStyle = useMemo(() => displayStyle(preferredStyle, interval), [interval, preferredStyle]);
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

  useSavePref('maPeriods', maPeriods);
  useSavePref('showMa', showMa);
  useSavePref('rsi', rsi);
  useSavePref('chartMode', chartMode);
  useSavePref('overlayVisibility', overlayVisibility);
  useSavePref('priceScaleMode', priceScaleMode);
  useSavePref('magnetMode', magnetMode);
  useSavePref('annotationsVisible', annotationsVisible);

  // Keep chart theme ref synced for stable callbacks
  const ctRef = useRef(ct);
  useEffect(() => { ctRef.current = ct; }, [ct]);


  // Clock shared with the polling controller.
  const lastLiveTickTimeRef = useRef<number>(0);

  // Currency-aware price labels — the hook owns the {state + mirrored ref} pair,
  // the symbol-reset, and the protocol-meta upgrade. `priceFormatRef` feeds the
  // chart's (creation-time) price formatter so the axis follows the currency
  // without re-creating the series.
  const { displayCurrency, priceFormatRef, onCurrencyMeta } = useCurrencyDisplay(symbol);
  // A daily UTC candle represents a date. Shifting midnight into New York
  // would put the crosshair, axis and chart context on the preceding day.
  const chartTz = interval === '1day' && onUTCTradeCalendar(symbol) ? 'UTC' : undefined;

  // Refs for scroll-based loading
  const allDataRef = useRef<ChartDataBar[]>([]);

  // Chart data state for hooks
  const [chartDataForHooks, setChartDataForHooks] = useState<ChartDataBar[]>([]);
  // The bars the agent's layers read: these, and the forming bar again whenever
  // a live fold moves its high or low, so a forecast's verdict follows the live
  // candle (useStableBars keeps the grid, so only the verdicts repaint).
  const [layerBars, setLayerBars] = useState<ChartDataBar[]>([]);
  // The bars on the price series (no greyed future): `bars[0..end)`, since a
  // replay steps along its tape rather than cutting it every bar. Read it
  // through `shownBars`.
  const shownRef = useRef<{ bars: ChartDataBar[]; end: number; cut?: ChartDataBar[] }>({ bars: [], end: 0 });
  const shownBars = useCallback((): ChartDataBar[] => {
    const shown = shownRef.current;
    if (shown.end === shown.bars.length) return shown.bars;
    return (shown.cut ??= shown.bars.slice(0, shown.end));
  }, []);
  // A replay's tape's extended-hours regions, worked out once per tape.
  const extRegionsRef = useRef<{ bars: ChartDataBar[]; regions: ExtRegions } | null>(null);

  // --- Bar replay: it decides which bars are shown; live updates wait while it is on ---
  const replay = useChartReplay({
    request: replayRequest, symbol, interval, chartTz, theme: theme === 'light' ? 'light' : 'dark',
    chartRef, seriesRef: candlestickSeriesRef, containerRef: chartContainerRef, liveTape: allDataRef,
    enabled: effectiveChartMode === 'custom', futureToggle: !showBaseline, viewStore: replayView,
    hostActive: active, embedded, priceFormat: { code: displayCurrency.code, places: displayCurrency.decimals },
  });
  const replaySession = replay.session;
  // The host's slots were built from the live quote; under a replay they read the playhead's.
  const withReplayView = (slot: React.ReactNode) => <ChartReplayViewContext.Provider value={replay.view}>{slot}</ChartReplayViewContext.Provider>;
  const futureColorsRef = useRef(replay.futureColors);
  const ghostedRef = useRef(false);
  futureColorsRef.current = replay.futureColors;

  // --- Price lines via hook ---
  const priceTargetsForAnnotations = overlayVisibility.priceTargets ? (overlayData?.priceTargets as any) : null;
  // Today's range, the previous close and the analysts' targets are live figures, which a replay is not at.
  useChartAnnotations(candlestickSeriesRef, stockMeta, quoteData, priceTargetsForAnnotations, annotationsVisible && !replay.active, symbol);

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
    indicators.rsi = series;
    indicators.label = label;
    return () => {
      pane.detachPrimitive(label);
      chart.removeSeries(series);
      indicators.rsi = undefined;
      indicators.label = undefined;
    };
  }, [chart, showRsi, indicators]);

  // --- Agent chart layers: drawn here, before the load effect, as the other overlays are ---
  const isCustom = effectiveChartMode === 'custom';
  const layerChartKey = chartKeyFor(workspaceId, symbol, interval);
  // Comments are kept on the chart its layers are drawn on, and only our chart draws them.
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
    clip: replay.active ? (layerBars.at(-1)?.time ?? -Infinity) : null,
  });
  const overlayMarkers = useMemo(
    () => (replay.markers.length ? [...layerDrawing.markers, ...replay.markers] : layerDrawing.markers),
    [layerDrawing.markers, replay.markers],
  );

  // --- Series markers via hook (earnings + grades + layer markers) ---
  // Under a replay, earnings and grades show from the first session after their date.
  useChartOverlays(candlestickSeriesRef, chartDataForHooks, earningsData as any, overlayData as any, overlayVisibility as any, symbol, overlayMarkers, theme as 'dark' | 'light', { chartTz, replaying: replay.active });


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
    // The native candle color is transparent while a custom glyph is drawn.
    const kind = priceStyleRef.current.candle;
    const visible = (line: { priceLineColor: string; title: string }) => (
      kind && kind !== 'standard' && !line.priceLineColor ? { ...line, priceLineColor: CLOSE_LINE_COLOR } : line);
    // A replayed bar is history: no session label and no official-close line.
    if (replaySession.active) {
      if (appliedSessionRef.current === 'replay') return;
      appliedSessionRef.current = 'replay';
      series.applyOptions(visible(PRICE_LINE_RESET));
      if (extCloseLineRef.current) {
        try { series.removePriceLine(extCloseLineRef.current); } catch (_) { /* ok */ }
        extCloseLineRef.current = null;
      }
      return;
    }

    const session = deriveMarketSession({
      symbol: symbolRef.current,
      interval: intervalRef.current,
      phase: marketPhaseRef.current,
      headBarTime: head.time, headTradeDay: head.tradeDay,
    });
    const { line, closeLine, signature } = sessionPresentation(session, marketPhaseRef.current, snapshotRef.current, tRef.current);
    if (signature === appliedSessionRef.current) return;
    appliedSessionRef.current = signature;
    series.applyOptions(visible(line));

    if (extCloseLineRef.current) {
      try { series.removePriceLine(extCloseLineRef.current); } catch (_) { /* ok */ }
      extCloseLineRef.current = null;
    }
    if (closeLine) {
      extCloseLineRef.current = series.createPriceLine({
        ...closeLine,
        color: CLOSE_LINE_COLOR,
        lineWidth: 1,
        lineStyle: LineStyle.Dashed,
        axisLabelVisible: true,
      });
    }
  }, [replaySession]);

  // A socket append and a revision both touch only the last plotted point.
  // Overlays also need the new timeline when a bucket opens.
  // A replay steps through here too, along its tape: the head is
  // `data[end - 1]`, `historical` when greyed future bars sit after it, and
  // `quiet` when it hands the bars to React itself, throttled.
  const updateHead = useCallback((data: ChartDataBar[], previous: ChartDataBar, { historical = false, quiet = false, end = data.length } = {}) => {
    const head = data[end - 1];
    const { time, open, high, low, close } = head;
    shownRef.current = { bars: data, end };
    candlestickSeriesRef.current?.update({ time, open, high, low, close }, historical);
    baselineSeriesRef.current?.update({ time, value: close });
    const ct = ctRef.current;
    const extended = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(intervalRef.current);
    // A greyed bar with no volume is empty already, and the library (5.2.1)
    // drops the next bar's volume when an empty point is written over one.
    if (!historical || head.volume != null) {
      volumeSeriesRef.current?.update(volumePoints(end > 1 ? [data[end - 2], head] : [head], ct, extended).at(-1)!, historical);
    }
    const appended = previous.time !== time;
    if (appended) {
      if (!quiet) setChartDataForHooks(shownBars());
      if (extended && (getExtendedHoursType(previous.time) || getExtendedHoursType(time))) {
        let regions: ExtRegions;
        if (end === data.length) regions = computeExtendedHoursRegions(data);
        else {
          const cached = extRegionsRef.current?.bars === data ? extRegionsRef.current : null;
          const all = cached?.regions ?? computeExtendedHoursRegions(data);
          extRegionsRef.current = { bars: data, regions: all };
          regions = regionsUpTo(all, data, end);
        }
        extHoursBgRef.current?.setRegions(regions);
      }
    }
    if (!quiet && (appended || previous.high !== high || previous.low !== low)) setLayerBars(shownBars());
    applySessionPresentation(head);
    if (!appended && previous.close === close) return;

    indicators.updateHead(data, enabledMaPeriodsRef.current, rsiPeriodRef.current, appended, end);
  }, [applySessionPresentation, indicators, shownBars]);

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
  // REST poll still runs as the authoritative correction.
  const { quote: dayQuote } = useQuote(symbol, {
    isIndex: isIndexFamilySpelling(symbol),
    enabled: interval === '1day' && effectiveChartMode === 'custom',
  });
  useEffect(() => {
    if (interval !== '1day' || effectiveChartMode !== 'custom' || replay.active) return;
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
    updateHead(folded, prev[prev.length - 1]);
  }, [dayQuote, interval, marketPhase, effectiveChartMode, updateHead, replay.active]);

  // Temporarily reveal our hidden chart for capture, then restore.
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

  // Re-apply when the snapshot's official-close inputs or the language move —
  // the signature carries the close-line price and the words, so an unchanged
  // snapshot is a no-op.
  useEffect(() => {
    const data = allDataRef.current;
    if (data.length > 0) applySessionPresentation(data[data.length - 1]);
  }, [snapshot?.previous_close, snapshot?.regular_trading_change, t, applySessionPresentation]);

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
  // `future`: a replay's bars past its playhead, drawn greyed after `data`.
  const updateSeriesData = useCallback((data: ChartDataBar[], future?: ChartDataBar[]) => {
    const ct = ctRef.current;
    const applyExt = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(intervalRef.current);
    const ghost = futureColorsRef.current;
    shownRef.current = { bars: data, end: data.length };
    // Greyed future bars must not show the last bar's price: no axis label, no line.
    const ghosted = !!future?.length;
    if (ghostedRef.current !== ghosted) {
      ghostedRef.current = ghosted;
      const last = { lastValueVisible: !ghosted, priceLineVisible: !ghosted };
      candlestickSeriesRef.current?.applyOptions(last);
      volumeSeriesRef.current?.applyOptions(last);
    }

    // Candlestick
    if (candlestickSeriesRef.current) {
      candlestickSeriesRef.current.setData(future?.length
        ? [...data, ...future.map(({ time, open, high, low, close }) => ({ time, open, high, low, close, color: ghost.candle, wickColor: ghost.candle, borderColor: ghost.candle }))]
        : data);
      baselineSeriesRef.current?.setData(data.map(d => ({ time: d.time, value: d.close })));
    }

    // Volume histogram — dim extended-hours bars
    if (volumeSeriesRef.current) {
      const points = volumePoints(data, ct, applyExt);
      volumeSeriesRef.current.setData(future?.length
        ? [...points, ...future.map(({ time, volume }) => (volume == null
          ? { time: time as UTCTimestamp }
          : { time: time as UTCTimestamp, value: volume, color: ghost.volume }))]
        : points);
    }

    // Extended-hours background shading
    if (extHoursBgRef.current) {
      if (applyExt) {
        extHoursBgRef.current.setRegions(computeExtendedHoursRegions(data));
        extHoursBgRef.current.setColors(extBgColors(ct));
      } else {
        extHoursBgRef.current.setRegions([]);
      }
    }

    // Session presentation (last-value line + after-hours close line)
    if (data.length > 0) {
      applySessionPresentation(data[data.length - 1]);
    }

    indicators.setData(data, enabledMaPeriodsRef.current, rsiPeriodRef.current);

    // Update chart data state for overlay hooks
    setChartDataForHooks(data);
    setLayerBars(data);
  }, [applySessionPresentation, indicators]);

  // --- Live forming-bar delta-poll (shared controller) ---
  // A new basis needs a full seed so the timeline and indicators stay consistent. `seedMeta` seeds the
  // watermark + currency from the initial loader's metadata. A series rebuilt
  // server-side re-runs that loader (`historyEpoch`), never a splice.
  const [historyEpoch, setHistoryEpoch] = useState(0);
  const { seedMeta, loadFailed, beginLoad, applyTick } = useLiveBars(symbol, interval, {
    enabled: effectiveChartMode === 'custom' && !replay.active,
    chartTz,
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
      setError(null);
    },
  });

  // The chart's bars changed: a replay draws its playhead again, else they go up as they are.
  const drawTape = useCallback(() => {
    if (!replaySession.redraw()) updateSeriesData(allDataRef.current);
  }, [replaySession, updateSeriesData]);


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

    const t0 = ctRef.current;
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
        // Only very short daily histories need space before the first bar.
        fixLeftEdge: true,
        // A panel opening beside the chart keeps the dates in view, not the
        // width of a candle, which would push them out of a narrower plot.
        lockVisibleTimeRangeOnResize: true,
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

    // At the left limit a resize keeps the first candle fixed and can push
    // the latest off screen when chat reopens. Preserve a full-history view.
    const scale = chart.timeScale();
    const keepHistoryVisible = () => {
      if (replaySession.active) return;
      const range = scale.getVisibleLogicalRange();
      const count = allDataRef.current.length;
      if (!count || !range || range.to < count - 1) return;
      if (range.from > 0 && scale.options().fixLeftEdge) return;
      if (intervalRef.current === '1day' && priceStyleRef.current.candle !== 'volume-profile') {
        const short = shortHistoryView(scale.width(), count);
        const padded = !scale.options().fixLeftEdge;
        if (short || padded) {
          setHistoryPadding(scale, !!short);
          scale.setVisibleLogicalRange(short ?? fullHistoryView(count));
          return;
        }
      }
      scale.setVisibleLogicalRange(range);
    };
    scale.subscribeSizeChange(keepHistoryVisible);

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
      indicators.averages.set(period, chart.addSeries(LineSeries, {
        color,
        lineWidth: 1,
        lineType: LineType.Curved,
        title: '',
        lastValueVisible: false,
        priceLineVisible: false,
      }));
    });

    // Subscribe to crosshair move for tooltip
    chart.subscribeCrosshairMove((param: MouseEventParams) => {
      // `point` is pane-local, so a crosshair over the RSI pane would place
      // the OHLC tooltip at the wrong height; the tooltip is a price-pane thing.
      if (!param.time || !param.point || (param.paneIndex ?? 0) !== 0) {
        if (tooltipStore.get().visible) tooltipStore.set({ visible: false, x: 0, y: 0, data: null });
        return;
      }
      const candleData = param.seriesData.get(pane.price) as CandlestickData | undefined;
      if (!candleData) {
        if (tooltipStore.get().visible) tooltipStore.set({ visible: false, x: 0, y: 0, data: null });
        return;
      }

      // Gather MA values from crosshair
      const maVals: Record<number, number> = {};
      const enabled = enabledMaPeriodsRef.current;
      MA_CONFIGS.forEach(({ period }) => {
        if (!enabled.includes(period)) return;
        const s = indicators.averages.get(period);
        if (!s) return;
        const val = param.seriesData.get(s);
        if (val && 'value' in val && val.value != null) maVals[period] = val.value;
      });

      const candleTime = (candleData.time ?? param.time) as number;
      const volumeData = param.seriesData.get(pane.volume) as HistogramData | undefined;
      const rsi = indicators.rsi && param.seriesData.get(indicators.rsi);
      const rsiVal = rsi && 'value' in rsi ? rsi.value : null;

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
          volume: volumeData?.value,
          maValues: maVals,
          rsiValue: rsiVal,
        },
      });
    });


    return () => {
      scale.unsubscribeSizeChange(keepHistoryVisible);
      displayRef.current = null;
      extHoursBgRef.current = null;
      extCloseLineRef.current = null;
      appliedSessionRef.current = null;
      candlestickSeriesRef.current = null;
      volumeSeriesRef.current = null;
      baselineSeriesRef.current = null;
      indicators.averages.clear();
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
  }, [priceFormatRef, indicators, tooltipStore, replaySession]); // Mount only

  useChartLocalization(chartRef, volumeSeriesRef);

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
      // Re-color volume bars (extended-hours aware); a replay redraws its own.
      if (!replaySession.redraw() && volumeSeriesRef.current && allDataRef.current.length > 0) {
        const data = allDataRef.current;
        const applyExt = isUSEquity(symbolRef.current) && EXTENDED_HOURS_INTERVALS.has(intervalRef.current);
        volumeSeriesRef.current.setData(volumePoints(data, ct, applyExt));
      }
      // Update extended-hours background color on theme change
      if (extHoursBgRef.current) {
        extHoursBgRef.current.setColors(extBgColors(ct));
      }
    }
    if (indicators.rsi) {
      indicators.rsi.applyOptions({
        lineColor: ct.rsiLine, topColor: ct.rsiTop, bottomColor: ct.rsiBottom,
      });
    }
    indicators.label?.setColor(ct.text);
  }, [ct, indicators, replaySession]);

  useEffect(() => {
    priceStyleRef.current = priceStyle;
    candlestickSeriesRef.current?.applyOptions(pricePaint(ct, priceStyle));
    displayRef.current?.configure(showBaseline ? undefined : {
      colors: ct, style: priceStyle, bars: () => shownRef.current,
    });
    appliedSessionRef.current = null;
    const last = allDataRef.current.at(-1);
    if (last) applySessionPresentation(last);
  }, [ct, priceStyle, showBaseline, applySessionPresentation]);

  // --- Effect: Price scale mode ---
  useEffect(() => {
    if (chartRef.current) {
      // A range set by hand is in the old mode's units, and the library (5.2.1) would read it in the new one's.
      chartRef.current.priceScale('right').applyOptions({ mode: priceScaleMode, autoScale: true });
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
        const s = indicators.averages.get(period);
        if (s) s.applyOptions({ visible: false });
      });

      // Under a replay, the session's previous close, as the replayed header
      // measures its change (the effect below follows it), never the live quote's.
      const prevClose = replaySession.active
        ? replayBaseline(replaySession.getState().quote, shownRef.current.bars[0]?.open)
        : (quoteData?.previousClose || quoteData?.open) as number | undefined;
      const basePrice: number = prevClose || (shownBars()[0]?.open ?? 0);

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
      const data = shownBars();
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
        const s = indicators.averages.get(period);
        if (s) s.applyOptions({ visible: true });
      });

      if (baselineSeriesRef.current) {
        try { chart.removeSeries(baselineSeriesRef.current); } catch (_) { /* ok */ }
        baselineSeriesRef.current = null;
      }
    }
  }, [showBaseline, quoteData, showVolume, ct, indicators, shownBars, replay.active, replaySession]);

  // The replayed baseline moves with the playhead.
  useEffect(() => {
    if (!showBaseline || !replay.active) return;
    let base: number | null = null;
    const follow = () => {
      const next = replayBaseline(replaySession.getState().quote, shownRef.current.bars[0]?.open);
      if (next == null || next === base) return;
      base = next;
      baselineSeriesRef.current?.applyOptions({ baseValue: { type: 'price', price: next } });
    };
    follow();
    return replaySession.subscribe(follow);
  }, [showBaseline, replay.active, replaySession]);

  const currentTickTime = useEffectEvent(() => liveTick?.time);
  const downgradeInterval = useEffectEvent(() => {
    if (interval !== '4hour' || supports4hInterval || !onIntervalChange) return false;
    onIntervalChange('1hour');
    return true;
  });
  const frameLoadedBars = useEffectEvent(() => {
    if (pendingRangeRef.current) {
      applyRangeView(pendingRangeRef.current);
      pendingRangeRef.current = null;
    } else {
      applyDefaultView();
    }
  });

  // --- Effect 2: Data loading (on symbol or interval change) ---
  useEffect(() => {
    const abortController = new AbortController();

    // Reset scroll-load state
    daily.current = undefined;
    allDataRef.current = [];
    setHistoryStatus('idle');
    historyPosition.set(null);
    beginLoad(currentTickTime());

    // Reset baseline on symbol/interval change
    setShowBaseline(false);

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

    // Clear stale chart data so previous interval/symbol doesn't linger under an error.
    // A replay stops on the bars it had and waits, at its time, for the next ones.
    const clearChartSeries = () => {
      shownRef.current = { bars: [], end: 0 };
      if (candlestickSeriesRef.current) candlestickSeriesRef.current.setData([]);
      if (volumeSeriesRef.current) volumeSeriesRef.current.setData([]);
      indicators.setData([], [], null);
      setChartDataForHooks([]);
      setLayerBars([]);
      replaySession.liveCleared();
    };

    // Immediately clear stale data so the price scale resets for the new symbol
    clearChartSeries();
    const loadData = async () => {
      setLoading(true);
      setError(null);

      try {
        const maxMaPeriod = Math.max(...enabledMaPeriodsRef.current, 0);
        const started = Date.now();
        const result = await fetchInitialBars(symbol, interval, { maxMaPeriod, signal: abortController.signal, chartTz });

        if (abortController.signal.aborted) return;

        const data = result?.data || [];

        if (Array.isArray(data) && data.length > 0) {
          if (interval === '1day') daily.current = dailySource(undefined, data.at(-1)!, result.meta?.marketPhase ?? null, started);
          allDataRef.current = data;

          // Surface loader metadata: seed the delta-poll watermark + currency
          // through the shared controller (watermark) and the currency hook.
          seedMeta(result.meta);
          replaySession.liveLoaded(result.meta?.priceTreatment);

          drawTape();

          if (!replaySession.active) frameLoadedBars();
          autoScalePrices(chartRef.current);
          setError(null);

          if (chartRef.current) {
            history.current = watchChartHistory({
              symbol, interval, chartTz, priceTreatment: result.meta?.priceTreatment,
              signal: abortController.signal, scale: chartRef.current.timeScale(), position: historyPosition,
              bars: () => allDataRef.current,
              prepend: merged => {
                allDataRef.current = merged;
                drawTape();
              },
              maxPeriod: () => Math.max(0, ...enabledMaPeriodsRef.current),
              onStatus: setHistoryStatus,
              paused: () => replaySession.ownsTape,
            });
          }
        } else {
          loadFailed(result?.error ? 'error' : 'empty');
          if (downgradeInterval()) return;
          clearChartSeries();
          replaySession.liveLoaded(result?.meta?.priceTreatment);
          replaySession.redraw();
          setError(result?.error ? 'load' : interval !== '1day' ? 'intraday' : 'notFound');
          if (typeof onStockMeta === 'function') onStockMeta(null);
        }
      } catch (err: unknown) {
        if (abortController.signal.aborted) return;
        loadFailed('error');
        if (downgradeInterval()) return;
        console.error('Failed to load stock data:', err);
        clearChartSeries();
        replaySession.liveLoaded(undefined);
        replaySession.redraw();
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
      history.current?.dispose();
      history.current = null;
    };
  }, [symbol, interval, chartTz, historyEpoch, historyPosition, onStockMeta, drawTape, replaySession, seedMeta, loadFailed, beginLoad, indicators]);

  // Fold each second into the current REST-seeded bucket, including 1min.
  useEffect(() => {
    if (!liveTick || !candlestickSeriesRef.current || effectiveChartMode !== 'custom' || replay.active) return;
    if (interval !== '1min' && !WS_FOLD_INTERVALS.has(interval)) return;
    const data = allDataRef.current;
    const folded = applyTick(liveTick);
    if (folded === data) return;
    updateHead(folded, data[data.length - 1]);
  }, [liveTick, interval, applyTick, effectiveChartMode, updateHead, replay.active]);

  // --- Effect 3: TimeScale options per interval ---
  useEffect(() => {
    const isIntraday = interval !== '1day';
    const showSeconds = interval === '1min';
    const opts = { timeVisible: isIntraday, secondsVisible: showSeconds };
    if (chartRef.current) chartRef.current.applyOptions({ timeScale: opts });
  }, [interval]);

  // The agent asks this open chart for a picture by the id its message carried.
  // Another symbol is another chart, so an ask about the last one goes unanswered.
  const viewId = useMemo(() => ({ symbol, id: randomUUID() }), [symbol]).id;

  const settings: ChartSettings = {
    ma: enabledMaPeriods,
    rsi: activeRsiPeriod,
    candle: priceStyle.candle ?? 'standard',
    volume: [...(priceStyle.volumeOverlays ?? ['session'])],
    scale: SCALE_NAMES[priceScaleMode] ?? 'normal',
  };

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
    viewId,
    symbol,
    interval,
    theme,
    settings,
    enabled: isCustom,
    explainEnabled: !chartComments.mode,
    defaultView,
    loading,
  });

  const describe = useStableHandler((also?: () => string[]): (Omit<ChartSnapshot, 'png'> & { of: string }) | null => {
    // Under a replay, the bars on screen: what follows the playhead is not shown.
    const lastBar = (replaySession.active ? shownBars() : allDataRef.current).at(-1);
    if (!lastBar) return null;
    // The view can run on into the empty room past the last bar, which is no date anyone is looking at.
    const view = chartLayers.handle.getView();
    const lastTime = secondsToLayerTime(lastBar.time, interval === '1day');
    const span = view ? { from: view.from, to: view.to < lastTime ? view.to : lastTime } : undefined;
    const { prices, rsiValue } = indicators.values.get();
    const averages = formatAverages(prices, displayCurrency.decimals);
    const style = showBaseline ? 'Baseline' : [settings.candle, ...settings.volume].join(' · ');
    const report = describeChart({
      symbol,
      interval,
      // The picture and every figure here are our chart's, in TradingView mode too:
      // the embed is an iframe that can be neither captured nor read.
      style: !isCustom ? `${style} (the app's built-in chart; the user has the TradingView chart open, which cannot be captured)` : style,
      span,
      scale: settings.scale,
      averages: settings.ma.filter((p) => averages[p] != null).map((p) => `MA${p}: ${averages[p]}`),
      rsi: settings.rsi == null ? null : { period: settings.rsi, value: rsiValue },
      layers: isCustom ? layerDrawing.visible.map((l) => l.layer.title) : [],
      replay: replay.view.get(),
      lastBar,
    });
    return { of: `${viewId}:${interval}`, view: viewId, report: [report, ...(also?.() ?? [])].join('\n'), span };
  });
  const captureOnScreen = useStableHandler(async (also?: () => string[]): Promise<ChartSnapshot | null> => {
    const asked = describe(also);
    if (!asked || !rootRef.current) return null;
    let { view, report, span } = asked;
    if (!isCustom) {
      const canvas = chartRef.current?.takeScreenshot();
      return canvas ? { view, report, span, png: canvas.toDataURL('image/png') } : null;
    }
    const { png } = await captureElement(rootRef.current, () => {
      const now = describe(also);
      // The same element draws the next ticker and interval: a picture of those is not the one asked for.
      if (now?.of !== asked.of) throw new Error('The chart changed before its picture was taken');
      ({ view, report, span } = now);
      return report;
    });
    return { view, png, report, span };
  });
  useEffect(() => {
    const answer = async () => {
      const shown = await captureOnScreen();
      return shown && { png: shown.png, report: shown.report };
    };
    if (isCustom && rootRef.current) return listenForCapture(viewId, rootRef.current, answer);
  }, [isCustom, viewId, captureOnScreen]);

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
    snapshot: captureOnScreen,
    getViewForContext: chartLayers.handle.getView,
    frameLayer: chartLayers.handle.frameLayer,
    showTimeRange: chartLayers.handle.showTimeRange,
  }));

  // --- Effect 4: Re-run updateSeriesData when MA/RSI config changes ---
  useEffect(() => {
    if (allDataRef.current.length > 0 || replaySession.active) drawTape();
  }, [chart, enabledMaPeriods, activeRsiPeriod, drawTape, replaySession]);

  useEffect(() => {
    history.current?.checkMa();
  }, [enabledMaPeriods]);

  const frameShortHistory = useCallback(() => {
    const scale = chartRef.current?.timeScale();
    // The padding is for the chart's own history, which a replay cuts and gives back.
    if (!scale || replaySession.active) return false;
    const short = intervalRef.current === '1day' && priceStyleRef.current.candle !== 'volume-profile'
      ? shortHistoryView(scale.width(), allDataRef.current.length) : null;
    setHistoryPadding(scale, !!short);
    if (short) scale.setVisibleLogicalRange(short);
    return !!short;
  }, [replaySession]);

  // --- Default view: auto-fit barSpacing + latest bar centered ---
  const applyDefaultView = useCallback(() => {
    if (!chartRef.current) return;
    const ts = chartRef.current.timeScale();
    const profiles = priceStyleRef.current.candle === 'volume-profile';
    const target = profiles ? PROFILE_SPACING : TARGET_BAR_SPACING[intervalRef.current] || 8;
    ts.applyOptions({ barSpacing: target });
    // The latest bar in a replay is the one at its playhead.
    const replaying = replaySession.active;
    const dataLen = replaying ? shownRef.current.end : allDataRef.current.length;
    if (dataLen === 0) { ts.scrollToRealTime(); return; }
    if (frameShortHistory()) return;
    const chartWidth = chartRef.current.options().width || chartContainerRef.current?.clientWidth || 800;
    const view = defaultBarsView({
      defaultView: profiles ? 'fill' : defaultViewRef.current, chartWidth, barSpacing: target, dataLen,
    });
    // Keep the daily gutter as history grows past the spacing cap. Other
    // intervals retain their own zoom and right margin.
    if (view.from < 0 && intervalRef.current === '1day' && !profiles && !replaying) {
      ts.setVisibleLogicalRange(fullHistoryView(dataLen));
    } else if (view.from < 0) {
      const span = (view.to - view.from) * dataLen / (dataLen - view.from);
      ts.setVisibleLogicalRange({ from: 0, to: Math.max(span, chartWidth / MAX_BAR_SPACING) });
    } else {
      ts.setVisibleLogicalRange(view);
    }
  }, [frameShortHistory, replaySession]);

  // Fit the visible window to a bottom-bar range preset: from the preset's
  // left edge (venue-date arithmetic on chart times) to just past the last
  // bar. 'All' fits the whole series. Clamps to available history.
  const applyRangeView = useCallback((rangeKey: string) => {
    if (!chartRef.current) return;
    const data = allDataRef.current;
    if (data.length === 0) return;
    const ts = chartRef.current.timeScale();
    const start = rangeStartChartSec(rangeKey, data[data.length - 1].time);
    const firstIdx = start == null ? 0 : data.findIndex((b) => b.time >= start);
    if (firstIdx === 0 && frameShortHistory()) return;
    if (start == null) { ts.fitContent(); return; }
    ts.setVisibleLogicalRange({
      from: Math.max(firstIdx, 0) - 0.5,
      to: data.length + 1.5, // small future gutter, TradingView-style
    });
  }, [frameShortHistory]);

  // The session draws through the chart's own writers.
  useLayoutEffect(() => replaySession.connect({
    draw: updateSeriesData,
    step: (tape, idx, historical) => updateHead(tape, tape[idx - 1], { historical, quiet: true, end: idx + 1 }),
    sync: (shown) => {
      setChartDataForHooks(shown);
      setLayerBars(shown);
    },
    restore: (view: LogicalRange | null, fixed: readonly FixedAxis[]) => {
      appliedSessionRef.current = null;
      updateSeriesData(allDataRef.current);
      if (view) chartRef.current?.timeScale().setVisibleLogicalRange(view);
      else applyDefaultView();
      autoScalePrices(chartRef.current, fixed.map((axis) => axis.pane));
      restoreAxes(chartRef.current, fixed);
      history.current?.resume();
    },
  }), [replaySession, updateSeriesData, updateHead, applyDefaultView]);

  const handleRangeSelect = useCallback((preset: RangePreset) => {
    const target = preset.interval === '4hour' && !supports4hInterval
      ? (preset.fallback ?? '1day')
      : preset.interval;
    setActiveRange(preset.key);
    autoScalePrices(chartRef.current);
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
    ts.applyOptions({ barSpacing: Math.min(current * 1.5, MAX_BAR_SPACING) });
  }, []);

  const handleZoomOut = useCallback(() => {
    if (!chartRef.current) return;
    const ts = chartRef.current.timeScale();
    const current = ts.options().barSpacing;
    ts.applyOptions({ barSpacing: Math.max(current / 1.5, 1) });
  }, []);

  const profile = useCandleProfiles(chartRef, displayRef, chartDataForHooks, symbol, interval,
    isCustom && !showBaseline && preferredStyle.candle === 'volume-profile', chart);
  const profileMode = priceStyle.candle === 'volume-profile';
  const previousProfile = useRef(profileMode);
  useEffect(() => {
    if (previousProfile.current !== profileMode && !activeRange) applyDefaultView();
    previousProfile.current = profileMode;
  }, [profileMode, activeRange, applyDefaultView]);

  const handleScrollToRealTime = useCallback(() => {
    autoScalePrices(chartRef.current);
    applyDefaultView();
  }, [applyDefaultView]);

  const handleAutoNormalize = useCallback(() => {
    if (!chartRef.current) return;
    autoScalePrices(chartRef.current);
    const ts = chartRef.current.timeScale();
    // Reset zoom to comfortable bar size, keeping current scroll position
    ts.applyOptions({ barSpacing: priceStyleRef.current.candle === 'volume-profile' ? PROFILE_SPACING : TARGET_BAR_SPACING[intervalRef.current] || 8 });
  }, []);

  const handleFitAll = useCallback(() => {
    autoScalePrices(chartRef.current);
    if (!frameShortHistory()) chartRef.current?.timeScale().fitContent();
  }, [frameShortHistory]);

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
          aria-pressed={showRsi} onClick={() => setRsi({ ...rsi, shown: !showRsi })}>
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
              onClick={() => setRsi({ period: p, shown: true })}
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


  // Built-in / TradingView mode toggle. Inline by default;
  // tucked into the overflow menu at the narrowest tier (phone widths).
  const renderModeButtons = () => (
    <div className="interval-selector">
      <button
        type="button"
        data-bracket="chip"
        className={`interval-btn open-style:control-voice${!isTV ? ' interval-btn-active' : ''}`}
        onClick={() => { setChartMode('custom'); setOpenMenu(null); }}
      >
        {t('marketView:chart.builtIn')}
      </button>
      <button
        type="button"
        data-bracket="chip"
        className={`interval-btn open-style:control-voice${isTV ? ' interval-btn-active' : ''}`}
        onClick={() => { setChartMode('tradingview'); setOpenMenu(null); }}
      >
        {t('marketView:chart.tradingView')}
      </button>
    </div>
  );

  const indicatorTrigger = useRef<HTMLButtonElement>(null);
  const hasIndicators = showRsi || showMa;
  const readouts = <IndicatorReadouts indicators={indicators} decimals={displayCurrency.decimals}
    periods={enabledMaPeriods} period={activeRsiPeriod} trigger={indicatorTrigger}
    hideMa={handleToggleMa} hideRsi={() => setRsi({ ...rsi, shown: false })} />;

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
        {toolbarLead && <div className="chart-toolbar-lead" ref={toolbarLeadRef}>{withReplayView(toolbarLead)}</div>}
        <ReplayShapeMeasure store={replay.view} measure={measureToolbar} />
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
                  {readouts}
                </div>
              )}
            </>
          )}
        </div>
        <div className="chart-tools-right">
          {!isTV && (
            <>
              {/* Comments on our chart, inline at every width, as the
                  other viewers keep their comment mode one click away. */}
              {chartComments.tools}
              {replay.button}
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
          {/* Mode switch, for a user who opted in. Our chart tucks it into the
              overflow menu at tier 4 to save room; TradingView mode keeps it
              inline so the required TV attribution is never hidden. */}
          {showModeSwitch && (
            <div className={`chart-mode-switcher${!isTV ? ' toolbar-item--mode' : ''}`}>
              {/* TV embed-terms attribution. Sibling of the pill so the pill's
                  own background stays symmetric. Only shown in TradingView
                  mode — anchors the attribution to the mode that actually
                  renders TV content. */}
              {isTV && <TradingViewAttribution />}
              {renderModeButtons()}
            </div>
          )}
          {toolbarTrail && <div className="chart-toolbar-trail" ref={toolbarTrailRef}>{withReplayView(toolbarTrail)}</div>}
        </div>
      </div>
      {/* The host's figures, then the indicator readouts, which have room
          here at every width the toolbar would have shed them at. */}
      {toolbarSubrow && (
        <div className="chart-subrow rule-b">
          {withReplayView(toolbarSubrow)}
          {!isTV && hasIndicators && <div className="chart-indicators chart-subrow-readouts">{readouts}</div>}
        </div>
      )}

      {/* ---- Charts area: shared flex container for both modes ---- */}
      <div style={{ flex: 1, position: 'relative', minHeight: 0, display: 'flex', flexDirection: 'column' }}>
        {/* Our chart: always in DOM with layout preserved for screenshot capture.
            In TradingView mode, positioned absolutely behind the TV widget (invisible). */}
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
              {historyStatus === 'settled' && interval === '1day' && chartDataForHooks[0] &&
                <HistoryStart position={historyPosition} time={chartDataForHooks[0].tradeDay ?? chartDataForHooks[0].time} />}
              {historyStatus === 'loading' && <HistoryLoading className={profile || priceStyle.candle === 'heikin-ashi' ? 'bottom-8' : undefined} />}
              {(historyStatus === 'failed' || historyStatus === 'rebuild') && (
                <button type="button" data-html2canvas-ignore="true" onClick={() => historyStatus === 'rebuild' ? setHistoryEpoch(n => n + 1) : history.current?.retry()}
                  className="tap-target absolute bottom-8 left-2 z-5 rounded-full bg-(--color-bg-elevated) px-3 py-1 text-xs text-(--color-accent-primary) shadow-(--shadow-card)">
                  {t('marketView:layouts.retryOlder')}
                </button>
              )}
            </div>
            {/* Beside the chart's element, not in it: comment mode takes every press in there. */}
            {replay.readout}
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
          {error && !replay.feedMode && (
            <div className="chart-error">
              <div className="chart-error-title">{t('marketView:chart.errorTitle')}</div>
              <div>{t(CHART_ERROR_COPY[error])}</div>
              <button type="button" className="tap-target mt-3 text-sm font-medium text-(--color-accent-primary) hover:underline"
                onClick={() => setHistoryEpoch(n => n + 1)}>
                {t('common.retry')}
              </button>
            </div>
          )}

          {/* ---- Bottom bar: viewing-window presets + venue clock (TradingView-style);
              a replay's transport in its place ---- */}
          {replay.transport ?? <div className="chart-bottom-bar rule-t">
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
          </div>}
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
