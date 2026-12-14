import type { Locale } from '@/lib/locale';
import type { Timeframe } from '@/lib/bars/chartId';

/**
 * What a chart on screen looks like, sent with a chat message so the agent's
 * snapshot can paint the same view: the instance, the theme, the language, the visible time
 * range and the size of the drawing region. Sent as the request's
 * `chart_views`, invisible to the user; the server hands it to the sandbox's
 * snapshot.
 *
 * Times are the chart's own convention (exchange wall clock, no zone):
 * Single charts use dates on 1day and minute precision otherwise. Layouts
 * preserve seconds across venues. `to` may lie past the last bar
 * when the user left room on the right.
 */
export interface LayoutWindow {
  linked: boolean;
  windows: [string, string][];
  right?: number[];
  selection?: { panel: string; from: number; to: number; match?: { time: number; length: number } };
  manual?: boolean[];
}

export type ChartView = {
  symbol: string;
  timeframe: Timeframe;
  theme: 'dark' | 'light';
  /** The reader's language, so the snapshot's labels read as theirs do. */
  locale: Locale;
  from: string;
  to: string;
  /** CSS px of the chart's canvas region: every pane and both axes, no toolbar. */
  width: number;
  height: number;
  layout?: LayoutWindow & { id: string };
};
