import type { ChartKey } from '@/lib/bars/chartId';
import { blockKind } from '@/packs/slots/chat';
import { planChartLayerCards, planReportChartCards, type ChartLayersCard } from './chartLayerGrouping';
import { InlineChartLayerCard } from './InlineChartLayerCard';

/** The block kind's name, which nothing stores: a transcript draws its blocks afresh. */
export const CHART_LAYERS_BLOCK = 'chart_layers';

function sameFields(a: object, b: object): boolean {
  const keys = Object.keys(a);
  if (keys.length !== Object.keys(b).length) return false;
  for (const key of keys) {
    if ((a as Record<string, unknown>)[key] !== (b as Record<string, unknown>)[key]) return false;
  }
  return true;
}

/** A card is rebuilt on every build, so it is compared by what it lists: an
 *  entry is the wire's own object, kept until its call's result changes. */
function sameCard(a: ChartLayersCard, b: ChartLayersCard): boolean {
  if (a.id !== b.id || a.key !== b.key || a.workspaceId !== b.workspaceId
    || a.symbol !== b.symbol || a.timeframe !== b.timeframe || a.layers.length !== b.layers.length) return false;
  return a.layers.every((layer, i) => layer === b.layers[i] || sameFields(layer, b.layers[i]));
}

/**
 * A chart's layers card, beside the first call of the message that published
 * on the chart. Every publish on it feeds the card, so it is a block of its
 * own rather than one call's artifact, and a chart's published layers are a
 * thing the reader works with, so a fold keeps it.
 */
export const chartLayersBlock = blockKind<ChartLayersCard>({
  plan(segments, toolCallProcesses, omit) {
    const plan = planChartLayerCards(segments, toolCallProcesses, omit as ReadonlySet<ChartKey> | undefined);
    return plan.size > 0 ? plan : null;
  },
  key: (card) => `chart-layers-${card.id}`,
  same: sameCard,
  retained: true,
  holdsForProse: true,
  Block: InlineChartLayerCard,
  reports(projected) {
    const plan = planReportChartCards(projected);
    return plan.byReport.size > 0 ? { byReport: plan.byReport, leftByMessage: plan.omitByMessage } : null;
  },
});
