/**
 * Bar replay on the single price chart: the session (`ReplaySession`), the
 * toolbar button that starts it and the transport bar under the chart.
 * `MarketChart` calls this once, near its other overlays, and wires the
 * session to its series with `connect`.
 *
 * The chart re-renders only when a replay starts or ends: the playhead moves
 * every frame, so what follows it (the transport, the replayed quote in the
 * host's header) subscribes to the session or the view store on its own.
 */

import React, { useEffect, useState, useSyncExternalStore, type RefObject } from 'react';
import { useTranslation } from 'react-i18next';
import { History } from 'lucide-react';
import type { IChartApi } from 'lightweight-charts';
import type { ChartBar } from '@/lib/bars';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import { createValueStore } from '@/lib/valueStore';
import { createThemeResolver, useThemeTokens } from '@/lib/themeTokens';
import type { ResolvedTheme } from '@/contexts/ThemeContext';
import { ReplaySession } from './ReplaySession';
import { ReplayTransport } from './ReplayTransport';
import { formatBarTime } from './replayFormat';
import { releaseClicked } from './replayKeys';
import { isDailyInterval, type ReplayQuote } from './replayModel';
import { quoteAsOf } from './replayQuote';
import type { ChartReplayView, ChartReplayViewStore } from './chartReplayView';
import type { TimelineColors } from './ReplayTimeline';
import './Replay.css';

type ReplayColorKey = keyof TimelineColors | 'future' | 'futureVolume';

// Canvas and series colors, named by the token they come from (see chartConstants).
const SOURCES: Record<ResolvedTheme, Record<ReplayColorKey, string>> = {
  dark: {
    track: '--color-border-default',
    played: 'rgba(230,230,228,0.16)',
    playhead: '--color-text-primary',
    future: 'rgba(155,159,166,0.3)',
    futureVolume: 'rgba(155,159,166,0.12)',
  },
  light: {
    track: '--color-border-default',
    played: 'rgba(31,31,30,0.12)',
    playhead: '--color-text-primary',
    future: 'rgba(95,94,90,0.28)',
    futureVolume: 'rgba(95,94,90,0.1)',
  },
};
const LITERALS: Record<ResolvedTheme, Record<ReplayColorKey, string>> = {
  dark: { ...SOURCES.dark, track: '#2E3033', playhead: '#E6E6E4' },
  light: { ...SOURCES.light, track: '#E6E6E6', playhead: '#1F1F1E' },
};
const resolveReplayColors = createThemeResolver(SOURCES, LITERALS);

export interface ChartReplay {
  session: ReplaySession;
  active: boolean;
  /** Greyed bars for "Show future". */
  futureColors: { candle: string; volume: string };
  /** The toolbar's Replay button. */
  button: React.ReactNode;
  /** In the range bar's place while a replay is on. */
  transport: React.ReactNode;
  /**
   * For the host's controls: the quote at the playhead, null while live. A
   * store, since it moves every bar; `shape` in it changes when the replayed
   * header's width can, for the toolbar's re-measure.
   */
  view: ChartReplayViewStore;
}

interface Args {
  symbol: string;
  interval: string;
  chartTz?: string;
  theme: ResolvedTheme;
  chartRef: RefObject<IChartApi | null>;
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
}

const activeOf = (session: ReplaySession) => () => session.getState().active;

export function useChartReplay({
  symbol, interval, chartTz, theme, chartRef, containerRef, liveTape, enabled, futureToggle = true, viewStore,
  hostActive = true,
}: Args): ChartReplay {
  const { t } = useTranslation();
  const locale = useLocale();
  const [session] = useState(() => new ReplaySession({ chart: chartRef, liveTape }));
  const active = useSyncExternalStore(session.subscribe, activeOf(session));
  const colors = useThemeTokens(resolveReplayColors, theme);
  const [ownView] = useState(() => createValueStore<ChartReplayView | null>(null));
  const view = viewStore ?? ownView;

  // Before the chart's load effect, so a switch reaches the session ahead of the bars it brings.
  useEffect(() => session.setContext({ symbol, interval, chartTz }), [session, symbol, interval, chartTz]);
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

  const button = enabled ? (
    <button type="button" className={cn('chart-tool-btn replay-btn tap-target', active && 'chart-tool-btn-active')}
      title={active ? t('marketView:replay.exit') : t('marketView:replay.start')}
      aria-label={active ? t('marketView:replay.exit') : t('marketView:replay.start')} aria-pressed={active}
      onClick={(e) => { releaseClicked(e); if (active) session.exit(); else session.startPlain(); }}>
      <History size={14} />
    </button>
  ) : null;
  const transport = active ? (
    <ReplayTransport session={session} colors={colors} futureToggle={futureToggle} keys={hostActive} />
  ) : null;

  return {
    session,
    active,
    futureColors: { candle: colors.future, volume: colors.futureVolume },
    button,
    transport,
    view,
  };
}
