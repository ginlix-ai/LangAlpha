/**
 * Bar replay on the single price chart: the session (`ReplaySession`), the
 * toolbar button that starts a plain replay, the transport bar under the
 * chart and the account readout over it. `MarketChart` calls this once, near
 * its other overlays, and wires the session to its series with `connect`.
 *
 * The chart re-renders only when a replay starts, ends or changes mode, or a
 * fill marker comes in: the playhead moves every frame, so what follows it
 * (the transport, the readout, the replayed quote in the host's header)
 * subscribes to the session or the view store on its own.
 */

import React, { useEffect, useMemo, useState, useSyncExternalStore, type RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { History } from 'lucide-react';
import { hashKey, useQuery, useQueryClient, type QueryClient, type QueryKey } from '@tanstack/react-query';
import type { IChartApi, ISeriesApi, SeriesMarker, Time } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { useLocale } from '@/hooks/useLocale';
import { useNarrowContainer } from '@/hooks/useNarrowContainer';
import { cn } from '@/lib/utils';
import { queryKeys } from '@/lib/queryKeys';
import { createValueStore } from '@/lib/valueStore';
import { createThemeResolver, useThemeTokens } from '@/lib/themeTokens';
import type { ResolvedTheme } from '@/contexts/ThemeContext';
import { ReplaySession, type ReplayRequest } from './ReplaySession';
import type { ReplayLabels } from './ReplayBrackets';
import { ReplayTransport } from './ReplayTransport';
import { ReplayReadout } from './ReplayReadout';
import { formatBarTime, formatReplayPercent, formatReplayQty } from './replayFormat';
import { releaseClicked } from './replayKeys';
import { quoteAsOf } from './replayQuote';
import { fetchDailyCloses, fetchReplayTape, type ReplayTapeLoader } from './replayTape';
import { isDailyInterval, type ReplayQuote } from './replayModel';
import type { ChartReplayView, ChartReplayViewStore } from './chartReplayView';
import type { TimelineColors } from './timelinePaint';
import './Replay.css';

/** A feed's bars are history: kept a while, so leaving a replay and coming back reads none again. */
const TAPE_STALE_MS = 10 * 60_000;

/**
 * Below this many pixels, on a phone or in a chat panel drawn in, the account
 * folds to one line, the transport stacks in rows and only the newest fills
 * keep their labels. Read off the chart, not the window, since a panel is
 * narrow in a wide window too.
 */
const NARROW_CHART = 560;

export type { ReplayRequest } from './ReplaySession';

/**
 * How many sessions wait on each tape read, per query client: charts on one
 * symbol, interval and window share a read, so one leaving cancels it only
 * when it was the last.
 */
const tapeConsumers = new WeakMap<QueryClient, Map<string, number>>();

/** One read per window, kept in the query cache, so an Exit and a second Replay read nothing again. */
function cachedTapeLoader(queryClient: QueryClient): ReplayTapeLoader {
  let counts = tapeConsumers.get(queryClient);
  if (!counts) tapeConsumers.set(queryClient, (counts = new Map()));
  const waiting = counts;
  return ({ signal, ...ask }) => {
    // The newest bars of an account still going on are still forming: kept, they would freeze.
    if (ask.fresh) return fetchReplayTape({ ...ask, signal });
    const queryKey: QueryKey = queryKeys.chartReplay.tape(ask.symbol, ask.interval, ask.chartTz ?? null, ask.start, ask.end, ask.priceTreatment ?? null);
    const hash = hashKey(queryKey);
    waiting.set(hash, (waiting.get(hash) ?? 0) + 1);
    let held = true;
    /** Stop waiting on the read; true when no session waits on it any more. */
    const release = () => {
      if (!held) return false;
      held = false;
      const left = (waiting.get(hash) ?? 1) - 1;
      if (left > 0) waiting.set(hash, left);
      else waiting.delete(hash);
      return left <= 0;
    };
    const leave = () => {
      if (release()) void queryClient.cancelQueries({ queryKey, exact: true });
    };
    signal?.addEventListener('abort', leave, { once: true });
    return queryClient.fetchQuery({
      queryKey,
      queryFn: ({ signal: querySignal }) => fetchReplayTape({ ...ask, signal: querySignal }),
      staleTime: TAPE_STALE_MS,
      // The loader asks a failed window again itself; a bad tape would only come back the same.
      retry: false,
      gcTime: TAPE_STALE_MS,
    }).finally(() => {
      signal?.removeEventListener('abort', leave);
      release();
    });
  };
}

type ReplayColorKey = keyof TimelineColors | 'future' | 'futureVolume';

// Canvas and series colors, named by the token they come from (see chartConstants).
const SOURCES: Record<ResolvedTheme, Record<ReplayColorKey, string>> = {
  dark: {
    track: '--color-border-default',
    playhead: '--color-text-primary',
    up: '--color-profit',
    down: '--color-loss',
    drawdown: 'rgba(248,81,73,0.5)',
    band: 'rgba(155,159,166,0.6)',
    bandMuted: 'rgba(155,159,166,0.3)',
    future: 'rgba(155,159,166,0.3)',
    futureVolume: 'rgba(155,159,166,0.12)',
  },
  light: {
    track: '--color-border-default',
    playhead: '--color-text-primary',
    up: '--color-profit',
    down: '--color-loss',
    drawdown: 'rgba(207,34,46,0.4)',
    band: 'rgba(95,94,90,0.42)',
    bandMuted: 'rgba(95,94,90,0.18)',
    future: 'rgba(95,94,90,0.28)',
    futureVolume: 'rgba(95,94,90,0.1)',
  },
};
const LITERALS: Record<ResolvedTheme, Record<ReplayColorKey, string>> = {
  dark: { ...SOURCES.dark, track: '#2E3033', playhead: '#E6E6E4', up: '#3FB950', down: '#F85149' },
  light: { ...SOURCES.light, track: '#E6E6E6', playhead: '#1F1F1E', up: '#1A7F37', down: '#CF222E' },
};
const resolveReplayColors = createThemeResolver(SOURCES, LITERALS);

export interface ChartReplay {
  session: ReplaySession;
  active: boolean;
  /** Replaying a feed, on bars the session picked (rather than the chart's own). */
  feedMode: boolean;
  /** The replayed fills, for the chart's one markers plugin. */
  markers: SeriesMarker<Time>[];
  /** Greyed bars for "Show future". */
  futureColors: { candle: string; volume: string };
  /** The toolbar's Replay button. */
  button: React.ReactNode;
  /** In the range bar's place while a replay is on. */
  transport: React.ReactNode;
  /** Over the chart's top-left corner, with a feed; laid beside the chart's own element, in the box they share. */
  readout: React.ReactNode;
  /**
   * For the host's controls: the quote at the playhead, null while live. A
   * store, since it moves every bar; `shape` in it changes when the replayed
   * header's width can, for the toolbar's re-measure.
   */
  view: ChartReplayViewStore;
}

interface Args {
  request: ReplayRequest | null | undefined;
  symbol: string;
  interval: string;
  chartTz?: string;
  theme: ResolvedTheme;
  chartRef: RefObject<IChartApi | null>;
  seriesRef: RefObject<ISeriesApi<'Candlestick'> | null>;
  containerRef: RefObject<HTMLElement | null>;
  liveTape: RefObject<ChartBar[]>;
  /** Off on the TradingView chart, which a replay cannot drive. */
  enabled: boolean;
  /** False where the chart draws no candles (the baseline), so greyed future bars would show nothing; turning it off clears "Show future". */
  futureToggle?: boolean;
  /** The host's store for the view, when it reads it outside the chart; else the hook keeps its own. */
  viewStore?: ChartReplayViewStore | null;
  /**
   * The host is on screen. A hidden one (a chat kept mounted behind another)
   * pauses its replay and leaves the keyboard to the one in front.
   */
  hostActive?: boolean;
  /** The chart is among a page's own content, which keeps its keys while the reader is not on the chart. */
  embedded?: boolean;
  /** The chart's price currency and places, for the readout's per-unit prices on the chart's scale. */
  priceFormat?: { code: string | null; places: number };
}

const activeOf = (session: ReplaySession) => () => session.getState().active;
const modeOf = (session: ReplaySession) => () => session.getState().mode;

export function useChartReplay({
  request, symbol, interval, chartTz, theme, chartRef, seriesRef, containerRef, liveTape, enabled, futureToggle = true, viewStore,
  hostActive = true, embedded = false, priceFormat,
}: Args): ChartReplay {
  const { t } = useTranslation();
  const locale = useLocale();
  const queryClient = useQueryClient();
  const [session] = useState(() => new ReplaySession({
    chart: chartRef, series: seriesRef, liveTape, loadTape: cachedTapeLoader(queryClient),
  }));
  const active = useSyncExternalStore(session.subscribe, activeOf(session));
  const mode = useSyncExternalStore(session.subscribe, modeOf(session));
  const markers = useSyncExternalStore(session.subscribeMarkers, session.getMarkers);
  const colors = useThemeTokens(resolveReplayColors, theme);
  const narrow = useNarrowContainer(containerRef, NARROW_CHART) === true;
  const [ownView] = useState(() => createValueStore<ChartReplayView | null>(null));
  const view = viewStore ?? ownView;

  // Before the chart's load effect, so a switch reaches the session ahead of the bars it brings.
  useEffect(() => session.setContext({ symbol, interval, chartTz }), [session, symbol, interval, chartTz]);
  // An intraday bar's change is measured from the session before's close; a daily one's is the bar before.
  const { data: daily } = useQuery({
    queryKey: queryKeys.chartReplay.closes(symbol),
    queryFn: ({ signal }) => fetchDailyCloses(symbol, signal),
    enabled: active && !isDailyInterval(interval),
    staleTime: TAPE_STALE_MS,
  });
  useEffect(() => session.setDailyCloses(daily ?? null), [session, daily]);
  useEffect(() => session.setRequest(enabled ? request ?? null : null), [session, request, enabled]);
  useEffect(() => {
    if (!enabled && session.active) session.exit();
  }, [session, enabled]);
  useEffect(() => () => session.dispose(), [session]);
  useEffect(() => {
    if (!hostActive) session.pause();
  }, [session, hostActive]);
  // With no candles drawn (the baseline) there are no bars to grey, so "Show
  // future" goes off rather than stay on for bars nobody sees.
  useEffect(() => {
    if (!futureToggle && session.getState().showFuture) session.setShowFuture(false);
  }, [session, futureToggle]);

  const labels = useMemo<ReplayLabels>(() => ({
    fill: (f) => t(f.side > 0 ? 'marketView:replay.fillBuy' : 'marketView:replay.fillSell', { qty: formatReplayQty(f.qty, locale) }),
    open: (o) => {
      const line = {
        side: t(o.side > 0 ? 'marketView:replay.long' : 'marketView:replay.short'),
        qty: formatReplayQty(o.qty, locale),
        ret: o.ret == null ? t('marketView:replay.returnUnknown') : formatReplayPercent(o.ret, locale),
      };
      return o.bars == null ? t('marketView:replay.openLineUncounted', line) : t('marketView:replay.openLine', { ...line, count: o.bars });
    },
    closed: (c) => {
      const ret = c.ret == null ? t('marketView:replay.returnUnknown') : formatReplayPercent(c.ret, locale);
      return c.bars == null ? ret : t('marketView:replay.closedTrip', { ret, count: c.bars });
    },
  }), [t, locale]);
  useEffect(() => session.setLook({ colors: { up: colors.up, down: colors.down, neutral: colors.playhead }, labels, narrow }), [session, colors, labels, narrow]);

  // The quote at the playhead, as the host's header reads it, kept outside
  // React state so a frame re-renders only what shows it.
  useEffect(() => {
    let quote: ReplayQuote | null | undefined;
    let interval = '';
    let future = false;
    const follow = () => {
      const s = session.getState();
      if (!s.active) {
        quote = undefined;
        view.set(null);
        return;
      }
      if (s.quote === quote && s.interval === interval && s.showFuture === future && view.get()) return;
      quote = s.quote;
      interval = s.interval;
      future = s.showFuture;
      const shown = s.quote;
      const status = shown
        ? t('marketView:replay.headerStatus', { date: formatBarTime(shown.bar.time, s.interval, locale) })
        : t('marketView:replay.headerLoading');
      // By length, not text: the date moves every bar, its width hardly ever.
      const shape = `${status.length}|${shown?.bar.close.toFixed(2).length ?? 0}|${shown?.prevClose?.toFixed(2).length ?? 0}`;
      // Chart times carry the venue's wall clock in their UTC fields.
      const at = shown && new Date(shown.bar.time * 1000).toISOString().slice(0, isDailyInterval(s.interval) ? 10 : 16).replace('T', ' ');
      view.set({ quote: (live) => quoteAsOf(live, shown), status, at, shape, showFuture: s.showFuture });
    };
    follow();
    const unsubscribe = session.subscribe(follow);
    return () => {
      unsubscribe();
      view.set(null);
    };
  }, [session, view, t, locale]);

  // A pan or zoom by hand hands the camera back to the reader.
  useEffect(() => {
    const el = containerRef.current;
    if (!active || !el) return;
    let from: { x: number; y: number } | null = null;
    const onWheel = () => session.noteManualCamera();
    const onDown = (e: PointerEvent) => { from = { x: e.clientX, y: e.clientY }; };
    const onMove = (e: PointerEvent) => {
      if (!from || !e.buttons) return;
      if (Math.abs(e.clientX - from.x) + Math.abs(e.clientY - from.y) > 4) {
        from = null;
        session.noteManualCamera();
      }
    };
    const onUp = () => { from = null; };
    el.addEventListener('wheel', onWheel, { passive: true });
    el.addEventListener('pointerdown', onDown);
    el.addEventListener('pointermove', onMove);
    window.addEventListener('pointerup', onUp);
    return () => {
      el.removeEventListener('wheel', onWheel);
      el.removeEventListener('pointerdown', onDown);
      el.removeEventListener('pointermove', onMove);
      window.removeEventListener('pointerup', onUp);
    };
  }, [active, containerRef, session]);

  const feedMode = mode === 'feed';
  // With nothing to leave to there is no Exit, and the toggle would be one.
  const canExit = !(active && feedMode && request?.onExit === null);
  const button = enabled && canExit ? (
    <button type="button" className={cn('chart-tool-btn replay-btn tap-target', active && 'chart-tool-btn-active')}
      title={active ? t('marketView:replay.exit') : t('marketView:replay.start')}
      aria-label={active ? t('marketView:replay.exit') : t('marketView:replay.start')} aria-pressed={active}
      onClick={(e) => { releaseClicked(e); if (active) session.exit(); else session.startPlain(); }}>
      <History size={14} />
    </button>
  ) : null;
  const transport = active ? (
    <ReplayTransport session={session} colors={colors} futureToggle={futureToggle} narrow={narrow} keys={hostActive} embedded={embedded} exit={canExit}
      onRetry={feedMode && request?.status === 'error' ? request.onRetry : undefined}
      symbols={feedMode ? request?.feed?.symbols : undefined} onSymbol={feedMode ? request?.onSymbol : undefined} />
  ) : null;
  const readout = active && feedMode ? <ReplayReadout session={session} narrow={narrow} priceFormat={priceFormat} /> : null;

  return {
    session,
    active,
    feedMode: active && feedMode,
    markers,
    futureColors: { candle: colors.future, volume: colors.futureVolume },
    button,
    transport,
    readout,
    view,
  };
}
