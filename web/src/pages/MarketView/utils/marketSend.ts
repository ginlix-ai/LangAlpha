import type { SlashCommand } from '@/components/ui/chat-input.types';
import type { ChartView } from '../types/chartView';
import { normalizeTimeframe } from '@/lib/bars/chartId';

/**
 * The skill's instruction: the chart the user is looking at, so the agent
 * draws on it (SYMBOL:timeframe) instead of guessing. `sym` is uppercased,
 * `tf` a normalized timeframe.
 */
export function marketViewAnnotationContext(sym: string, tf: string): string {
  return `The user is viewing the ${sym} chart on the ${tf} timeframe in MarketView. "The chart" is ${sym}:${tf}, built on bars("${sym}", "${tf}"), unless they name another ticker or interval.`;
}

/** Desktop and mobile carry the visible chart's skill alongside explicit commands. */
export function buildMarketSendContexts(
  symbol: string, interval: string, chartViews: ChartView[], layout?: string | null, commands: SlashCommand[] = [],
) {
  // A requested layout can still be loading (null). Only undefined denotes a single chart.
  const sym = symbol.toUpperCase();
  const name = layout === undefined ? 'chart-annotation' : 'chart-layout';
  const inspectable = chartViews.some(view => view.symbol === sym && view.layout?.id);
  const instruction = layout
    ? `MarketView ${interval} layout for ${sym}. Live inspection ${inspectable ? 'available' : 'unavailable'}. Visible data: ${layout}`
    : layout === undefined && sym ? marketViewAnnotationContext(sym, normalizeTimeframe(interval)) : undefined;
  const contexts: Record<string, unknown>[] = [{ type: 'skills', name, instruction }];
  for (const cmd of commands) {
    if (cmd.type === 'skill' && cmd.skillName && cmd.skillName !== name) {
      contexts.push({ type: 'skills', name: cmd.skillName });
    } else if (cmd.type === 'subagent') {
      contexts.push({ type: 'directive', content: 'User wishes you to complete this task using subagents.' });
    }
  }
  return { contexts, chartViews };
}
