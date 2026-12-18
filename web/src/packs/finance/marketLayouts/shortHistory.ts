import type { IChartApi, LogicalRange } from 'lightweight-charts';

type Scale = ReturnType<IChartApi['timeScale']>;
const DAILY_SPACING = 30;
const HISTORY_FRACTION = 0.8;

// Logical ranges include both end bars. Reserve the gutter after the last
// candle and leave unused space before the first, without adding fake dates.
export function shortHistoryView(width: number, count: number) {
  const span = width / DAILY_SPACING;
  const from = count - span * HISTORY_FRACTION;
  return count > 0 && from < 0 ? { from, to: from + span - 1 } : null;
}

export function fullHistoryView(count: number) {
  return { from: 0, to: count / HISTORY_FRACTION - 1 };
}

export function setHistoryPadding(scale: Scale, padded: boolean) {
  const fixLeftEdge = !padded;
  if (scale.options().fixLeftEdge !== fixLeftEdge) scale.applyOptions({ fixLeftEdge });
}

// The native left stop is always at logical zero. When a short chart
// needs padding, allow only that much backward travel at the current zoom.
export function constrainHistory(scale: Scale, range: LogicalRange, count: number) {
  // Report the boundary while the first candle is visible, including
  // when the chart has no padding and the label must sit inside the plot.
  if (range.from > 0.5) return null;
  if (range.from >= 0 || scale.options().fixLeftEdge) return 0;
  const span = range.to - range.from + 1;
  const limit = Math.min(0, count - span * HISTORY_FRACTION);
  const from = Math.max(range.from, limit);
  if (range.from < limit - 0.001) {
    scale.setVisibleLogicalRange({ from: limit, to: limit + span - 1 });
    return undefined;
  }
  return -from * scale.width() / span;
}
