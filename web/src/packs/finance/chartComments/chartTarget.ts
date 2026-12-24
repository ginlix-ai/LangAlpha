import { INTERVAL_LABEL } from '@/lib/bars/chartConstants';
import { TIMEFRAMES, chartParts } from '@/lib/bars/chartId';
import type { CommentTargetKind } from '@/packs/slots/commentAnchors';
import { CHART_TAB } from '../chat/chartTabName';

/** A chart as a line names it: "NVDA · 1D". */
export function chartTitle(chartId: string): string {
  const parts = chartParts(chartId);
  if (!parts) return chartId;
  return `${parts.symbol} · ${INTERVAL_LABEL[parts.timeframe] ?? parts.timeframe}`;
}

/** A timeframe as the chart's toolbar says it. */
export function timeframeLabel(timeframe: string): string {
  return INTERVAL_LABEL[timeframe] ?? timeframe;
}

function timeframeOrder(path: string): number {
  const timeframe = chartParts(path)?.timeframe;
  return timeframe ? TIMEFRAMES.indexOf(timeframe) : TIMEFRAMES.length;
}

/**
 * A market chart, kept by its id `SYMBOL:timeframe`, which is what its chart
 * layers are keyed by too. Its comments open on its tab, on its owner's
 * workspace always: a tab with none draws the panel's, which may be a
 * sibling's. Each timeframe is a record of its own, so the list names the
 * other timeframes' comments beside the one on screen.
 */
export const chartCommentTarget: CommentTargetKind = {
  title: chartTitle,
  opens({ path, workspaceId }, commentId) {
    const chart = chartParts(path);
    if (!chart) return null;
    const spec = { symbol: chart.symbol, timeframe: chart.timeframe, workspaceId };
    return { kind: 'pack', packKind: CHART_TAB, ask: commentId ? { ...spec, comment: commentId } : spec };
  },
  siblings: {
    group: (path) => chartParts(path)?.symbol ?? null,
    order: timeframeOrder,
    label: (path) => timeframeLabel(chartParts(path)?.timeframe ?? path),
  },
};
