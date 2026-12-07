import React, { Suspense, useCallback, useMemo } from 'react';
import { ExternalLink, TextSelect } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { chartParts } from '@/lib/bars/chartId';
import { ChartToolButton } from '@/pages/MarketView/components/ChartToolButton';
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
  const { symbol, timeframe } = spec;
  // An artifact from another workspace opens on that workspace's drawings.
  const chartWorkspaceId = spec.workspaceId ?? workspaceId;

  // The chart is a live view, so the context it hands over is a pointer to
  // what the user is looking at, not a copy of the data behind it.
  const addToContext = useCallback(() => {
    onAddContext?.({
      kind: 'chip',
      source: 'chart',
      label: `${symbol} · ${timeframe}`,
      snippet: t('filePanel:chartContextHint', { symbol, timeframe }),
    });
  }, [onAddContext, symbol, timeframe, t]);

  // The toolbar's interval switch is remembered on the tab, so coming back to
  // the chart finds it where it was left.
  const rememberInterval = useCallback((interval: string) => {
    onChange({ ...spec, timeframe: interval });
  }, [onChange, spec]);

  // The tab keeps its interval and the drawings it was showing, even where it
  // folds into another tab on that symbol, since the switch is the reader's.
  const onSwitchSymbol = useCallback((next: string) => {
    const ticker = chartTicker(next);
    if (ticker) onRetarget({ ...spec, symbol: ticker });
  }, [onRetarget, spec]);

  // The page opens on the same drawings the tab shows.
  const openInMarketView = useCallback(
    () => onOpenPage?.({ symbol, timeframe, workspaceId: spec.workspaceId }),
    [onOpenPage, symbol, timeframe, spec.workspaceId],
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
        <ChartToolButton onClick={addToContext} title={t('filePanel:addChartToContext')}>
          <TextSelect size={14} />
        </ChartToolButton>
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
        />
      </div>
    </Suspense>
  );
}
