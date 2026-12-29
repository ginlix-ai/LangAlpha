import type { Locale } from '@/lib/locale';
import type { Timeframe } from '@/lib/bars/chartId';
import type { CandleType, VolumeType } from '@/packs/finance/marketLayouts/model.mjs';

/**
 * What a chart on screen looks like, sent with a chat message so the agent's
 * snapshot can paint the same view: the instance, the theme, the language, the visible time
 * range and the size of the drawing region. Sent as the request's
 * `chart_views`, invisible to the user; the server hands it to the sandbox's
 * snapshot.
 *
 * Top-level times are exchange wall clock. Intraday layout windows and
 * selections use UTC so a change of venue mix preserves the same instants.
 * Daily layouts keep their chart coordinates. `to` may lie past the last bar
 * when the user left room on the right.
 */
export interface LayoutWindow {
  id: string;
  linked: boolean;
  /** Keep the pane index even when its interval has no bars. */
  windows: ([string, string] | null)[];
  right?: number[];
  selection?: { panel: string; from: number; to: number; match?: { time: number; length: number } };
  timeframes?: Timeframe[];
  manual?: boolean[];
}

/**
 * What the reader has the single chart draw. Theirs across symbols, and only
 * their browser holds it, so a snapshot has no other way to know it.
 */
export interface ChartSettings {
  /** Periods of the moving averages shown. */
  ma: number[];
  /** Period of the RSI pane, or null when it is off. */
  rsi: number | null;
  candle: CandleType;
  volume: VolumeType[];
  scale: 'normal' | 'log' | 'percent';
}

type ViewInfo = {
  symbol: string;
  timeframe: Timeframe;
  theme: 'dark' | 'light';
  /** The reader's language, so the snapshot's labels read as theirs do. */
  locale: Locale;
  /** CSS px of the chart's canvas region: every pane and both axes, no toolbar. */
  width: number;
  height: number;
};

/** `id` is the chart on this page, for the agent to ask a live picture of; a layout's is `layout.id`. */
export type SingleChartView = ViewInfo & { id: string; from: string; to: string; settings: ChartSettings; layout?: undefined };
// A layout can have healthy panes even when the primary interval has no bars.
export type ChartView = SingleChartView | (ViewInfo & { layout: LayoutWindow } & (
  { from: string; to: string } | { from: null; to: null }
));
