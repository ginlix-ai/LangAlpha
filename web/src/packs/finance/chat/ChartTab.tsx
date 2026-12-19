import React, { Suspense, useCallback, useMemo } from 'react';
import { ExternalLink, TextSelect } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { chartParts } from '@/lib/bars/chartId';
import { ChartToolButton } from '@/pages/MarketView/components/ChartToolButton';
import { useChartReplayView } from '../replay/chartReplayView';
import { QuoteListDrawer } from '@/pages/MarketView/components/quoteList/QuoteListDrawer';
import type { PackTabProps } from '@/packs/slots/filePanel';
import { chartTicker, type ChartSpec } from './chartTabKind';
import './ChartTab.css';

// The chart stack (lightweight-charts, html2canvas) stays out of the panel's
// bundle until a chart tab is looked at.
const MarketChartSurface = React.lazy(() =>
  import('@/pages/MarketView/components/MarketChartSurface').then((m) => ({ default: m.MarketChartSurface })),
);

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
export function ChartTab({ spec, tabId: id, workspaceId, onChange, onRetarget, onAddContext, onOpenPage, commentUi, active }: PackTabProps<ChartSpec>): React.ReactElement {
  const { t } = useTranslation();
  const { symbol, timeframe, layoutId } = spec;
  // A chip stays tied to the surface it was added from, even if the tab is retargeted.
  const layoutContext = useMemo(() => ({ symbol, layoutId, current: null as (() => string) | null }), [symbol, layoutId]);
  const selectLayout = useCallback((id?: string) => onChange({ ...spec, layoutId: id }), [onChange, spec]);
  // An artifact from another workspace opens on that workspace's drawings.
  const chartWorkspaceId = spec.workspaceId ?? workspaceId;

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

  const headerActions = useMemo(() => (
    <>
      <QuoteListDrawer symbol={symbol} onPick={onSwitchSymbol} />
      {onAddContext && (
        <AddToContextButton onAdd={addToContext} />
      )}
      {onOpenPage && (
        <ChartToolButton onClick={openInMarketView} title={t('filePanel:openInMarketView')}>
          <ExternalLink size={14} />
        </ChartToolButton>
      )}
    </>
  ), [symbol, onSwitchSymbol, onAddContext, addToContext, onOpenPage, openInMarketView, t]);

  return (
    <Suspense fallback={null}>
      <div className="file-panel-chart-pane">
        <MarketChartSurface
          symbol={symbol}
          timeframe={timeframe}
          workspaceId={chartWorkspaceId}
          onIntervalChange={rememberInterval}
          onSwitchSymbol={onSwitchSymbol}
          headerActions={headerActions}
          comments={comments}
          layoutTab={{ spec, select: selectLayout, contextRef: layoutContext }}
          active={active}
        />
      </div>
    </Suspense>
  );
}

/**
 * The chip hands the agent a pointer to the live chart, which a replay is not
 * showing, so while the chart replays the button stays put and says why it
 * does nothing. It reads the replay from the chart.
 */
function AddToContextButton({ onAdd }: { onAdd: () => void }): React.ReactElement {
  const { t } = useTranslation();
  const replaying = useChartReplayView() != null;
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
