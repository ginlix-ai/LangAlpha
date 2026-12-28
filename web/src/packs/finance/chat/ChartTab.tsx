import React, { Suspense, useCallback, useEffect, useMemo } from 'react';
import { ExternalLink, TextSelect } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { withCopy } from '@/i18n';
import { ChartComposerContext } from '@/components/chart/chartComposer';
import { chartParts } from '@/lib/bars/chartId';
import { ChartToolButton } from '@/pages/MarketView/components/ChartToolButton';
import { useChartReplayView } from '../replay/chartReplayView';
import { Button } from '@/components/ui/button';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { QuoteListDrawer } from '@/pages/MarketView/components/quoteList/QuoteListDrawer';
import type { PackTabProps } from '@/packs/slots/filePanel';
import type { ReplayRequest } from '@/packs/finance/replay/useChartReplay';
import { useReplayFeed } from '@/packs/finance/replay/useReplayFeed';
import { chartTicker, type ChartSpec } from './chartTabKind';
import './ChartTab.css';

// The chart stack (lightweight-charts, html2canvas) stays out of the panel's
// bundle until a chart tab is looked at. Its comments read copy the chat has
// loaded by then, and a page drawing the tab (`PackTabEmbed`) has not.
const MarketChartSurface = React.lazy(withCopy(
  () => import('@/pages/MarketView/components/MarketChartSurface').then((m) => ({ default: m.MarketChartSurface })),
  ['chatView', 'pageViewer'],
));

/**
 * One surface per active chart: its websocket and drawn state are its own, so
 * a tab switch away tears it down and coming back reopens it on the remembered
 * interval. A symbol switch is followed in place, the way the MarketView page
 * does it: the surface resubscribes, reloads bars and resyncs annotations off
 * the prop, so nothing here remounts it. The chart's own header carries the
 * ticker (which changes the symbol in place) and the panel's actions: the
 * watchlist and holdings drawer, which switches it the same way, add to
 * context and open in the market page. It needs no crumb row.
 */
export function ChartTab({ spec, tabId: id, workspaceId, onChange, onRetarget, onAddContext, onOpenPage, commentUi, active, fixedView }: PackTabProps<ChartSpec>): React.ReactElement {
  const { t } = useTranslation();
  const { symbol, timeframe, layoutId } = spec;
  // A chip stays tied to the surface it was added from, even if the tab is retargeted.
  const layoutContext = useMemo(() => ({ symbol, layoutId, current: null as (() => string) | null }), [symbol, layoutId]);
  // A layout draws no replay, so picking one leaves the replay the tab was in.
  const selectLayout = useCallback((id?: string) => {
    const { replay: _left, ...rest } = spec;
    onChange(id ? { ...rest, layoutId: id } : { ...spec, layoutId: undefined });
  }, [onChange, spec]);
  // An artifact from another workspace opens on that workspace's drawings; a page about no workspace has none.
  const chartWorkspaceId = spec.workspaceId || workspaceId || undefined;

  // The chart is a live view, so the context it hands over is a pointer to
  // what the user is looking at, not a copy of the data behind it.
  const addToContext = useCallback(() => {
    const added = layoutContext.current?.() ?? t('filePanel:chartContextHint', { symbol, timeframe: layoutId ? t('marketView:layouts.picker') : timeframe });
    onAddContext?.({
      kind: 'chip',
      source: 'chart',
      label: `${symbol} · ${layoutId ? t('marketView:layouts.picker') : timeframe}`,
      // The composer reads this when sending. Keep the original if the tab closed.
      get snippet() { return layoutContext.current?.() ?? added; },
    });
  }, [onAddContext, symbol, timeframe, layoutId, layoutContext, t]);

  // The toolbar's interval switch is remembered on the tab, so coming back to
  // the chart finds it where it was left.
  const rememberInterval = useCallback((interval: string) => {
    onChange({ ...spec, layoutId: undefined, timeframe: interval });
  }, [onChange, spec]);

  // The tab keeps its interval and the drawings it was showing, even where it
  // folds into another tab on that symbol, since the switch is the reader's.
  const onSwitchSymbol = useCallback((next: string) => {
    const ticker = chartTicker(next);
    if (ticker) onRetarget({ ...spec, symbol: ticker });
  }, [onRetarget, spec]);

  // The page opens on the same drawings the tab shows.
  const openInMarketView = useCallback(
    () => onOpenPage?.({ symbol, timeframe, workspaceId: spec.workspaceId, layoutId }),
    [onOpenPage, symbol, timeframe, spec.workspaceId, layoutId],
  );

  // A comment on another of the chart's timeframes, from its list, comes
  // forward as one the chat names does: the tab moves to that timeframe and
  // the layer opens its card once its pin is placed.
  const comments = useMemo(() => {
    if (!commentUi) return null;
    const openComment = (chartId: string, commentId: string) => {
      const chart = chartParts(chartId);
      if (!chart) return;
      rememberInterval(chart.timeframe);
      commentUi.requestFocus({ kind: 'chart', path: chartId, commentId });
    };
    return { ui: commentUi, tabId: id, active, openComment };
  }, [commentUi, id, active, rememberInterval]);

  // A replay opens at the interval its account was run at, once per feed; the
  // reader can move the chart after that, the playhead keeps its time. The
  // chart waits for the feed, so it reads its bars once, at that interval,
  // rather than at the tab's and then again.
  const { replay } = spec;
  const fed = useReplayFeed(replay, chartWorkspaceId);
  const feed = fed?.feed ?? null;
  const awaitingFeed = fed?.status === 'loading';
  // Until the tab has moved to the feed's interval, the chart is drawn at it.
  const moving = !!feed && !replay?.opened;
  const feedInterval = moving ? feed.interval : null;
  useEffect(() => {
    if (moving && spec.replay) onChange({ ...spec, timeframe: feedInterval ?? spec.timeframe, replay: { ...spec.replay, opened: true } });
  }, [moving, feedInterval, spec, onChange]);
  // On a page about the replay, leaving it would leave the page nothing.
  const leaveReplay = useMemo(() => (fixedView ? null : () => {
    const { replay: _left, ...live } = spec;
    onChange(live);
  }), [fixedView, spec, onChange]);
  const account = fed?.account;
  const status = fed?.status;
  const feedError = fed?.error ?? null;
  const retryFeed = fed?.retry;
  const updatedAt = fed?.updatedAt;
  const stale = fed?.stale;
  const replayRequest = useMemo<ReplayRequest | null>(() => (account && status ? {
    account,
    feed,
    updatedAt,
    stale,
    status,
    error: feedError,
    onRetry: retryFeed,
    onExit: leaveReplay,
    onSymbol: onSwitchSymbol,
  } : null), [account, status, feed, updatedAt, stale, feedError, retryFeed, leaveReplay, onSwitchSymbol]);

  const headerActions = useMemo(() => (
    <>
      <QuoteListDrawer symbol={symbol} onPick={onSwitchSymbol} />
      {onAddContext && (
        <AddToContextButton onAdd={addToContext} requested={!!replay} />
      )}
      {onOpenPage && (
        <ChartToolButton onClick={openInMarketView} title={t('filePanel:openInMarketView')}>
          <ExternalLink size={14} />
        </ChartToolButton>
      )}
    </>
  ), [symbol, onSwitchSymbol, onAddContext, addToContext, replay, onOpenPage, openInMarketView, t]);

  const shownTimeframe = feedInterval ?? timeframe;
  // One wait for the account and then for the chart's own code, so the pane is never blank.
  const waiting = (
    <div className="file-panel-chart-wait">
      <div role="status"><TextShimmer as="span" duration={1.5}>{t(replay ? 'marketView:replay.loading' : 'marketView:chart.loadingData')}</TextShimmer></div>
      {/* The transport, with its own Exit, comes up with the chart. */}
      {replay && leaveReplay && <Button variant="outline" size="sm" onClick={leaveReplay}>{t('marketView:replay.exit')}</Button>}
    </div>
  );
  const pane = (
    <div className="file-panel-chart-pane">
      {awaitingFeed ? waiting : (
        <Suspense fallback={waiting}>
          <MarketChartSurface
            symbol={symbol}
            timeframe={shownTimeframe}
            workspaceId={chartWorkspaceId}
            onIntervalChange={rememberInterval}
            onSwitchSymbol={onSwitchSymbol}
            headerActions={headerActions}
            comments={comments}
            // A layout draws no replay, so on a page about one there are none to pick.
            layoutTab={fixedView && replay ? undefined : { spec, select: selectLayout, contextRef: layoutContext }}
            replay={replayRequest}
            active={active}
            embedded={fixedView}
          />
        </Suspense>
      )}
    </div>
  );
  // A page's own chat, if it has one, is not this chart's: it takes no ask from it and reads no view of it.
  return fixedView ? <ChartComposerContext value={null}>{pane}</ChartComposerContext> : pane;
}

/**
 * The chip hands the agent a pointer to the live chart, which a replay is not
 * showing, so while the tab asks for a replay (its feed still loading
 * included) or the chart replays, the button stays put and says why it does
 * nothing. It reads a replay started on the chart itself from the chart.
 */
function AddToContextButton({ onAdd, requested }: { onAdd: () => void; requested: boolean }): React.ReactElement {
  const { t } = useTranslation();
  const replaying = useChartReplayView() != null || requested;
  return (
    <ChartToolButton
      onClick={replaying ? undefined : onAdd}
      aria-disabled={replaying || undefined}
      className={replaying ? 'chart-tool-btn--unavailable' : undefined}
      title={t(replaying ? 'filePanel:addChartToContextReplay' : 'filePanel:addChartToContext')}
    >
      <TextSelect size={14} />
    </ChartToolButton>
  );
}
