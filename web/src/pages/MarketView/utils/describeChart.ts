/** What a picture of the single chart shows, in words for the agent. English and en-US digits: prompt text, not display. */

import type { ChartReplayView } from '@/packs/finance/replay/chartReplayView';
import { replayStop } from '@/packs/finance/replay/chartReplayView';

export interface ChartOnScreen {
  symbol: string;
  interval: string;
  /** Candle and volume style, or what stands in for them. */
  style: string;
  /** The dates on screen; none in TradingView mode, whose chart cannot be read. */
  span: { from: string; to: string } | undefined;
  scale: 'normal' | 'log' | 'percent';
  /** Each average shown, as `MA20: 170.50`. */
  averages: string[];
  rsi: { period: number; value: string | number | null | undefined } | null;
  /** Titles of the agent's layers drawn on it. */
  layers: string[];
  replay: ChartReplayView | null;
  /** The last bar drawn: the playhead's under a replay. */
  lastBar: { open: number; high: number; low: number; close: number; volume?: number | null };
}

export function describeChart(chart: ChartOnScreen): string {
  const { span, rsi, lastBar } = chart;
  const lines = [
    `Chart: ${chart.symbol}, ${chart.interval === '1day' ? 'Daily' : chart.interval}`,
    `Chart mode: ${chart.style}`,
  ];
  if (span) lines.push(`On screen: ${span.from} to ${span.to}`);
  if (chart.scale !== 'normal') lines.push(`Price scale: ${chart.scale}`);
  if (chart.averages.length) lines.push(`Moving averages shown: ${chart.averages.join(', ')}`);
  if (rsi) lines.push(`RSI(${rsi.period}): ${rsi.value ?? 'N/A'}`);
  if (chart.layers.length) lines.push(`Chart layers shown: ${chart.layers.join('; ')}`);
  if (chart.replay) lines.push(replayStop(chart.replay));
  lines.push(`Latest candle: O ${lastBar.open} H ${lastBar.high} L ${lastBar.low} C ${lastBar.close} Vol ${lastBar.volume?.toLocaleString('en-US') ?? 'N/A'}`);
  return lines.join('\n');
}
