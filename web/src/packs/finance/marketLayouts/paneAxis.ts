import { INTERVAL_SECONDS, timezoneForSymbol } from '@/lib/bars';
import { barRequestDate } from '@/lib/bars/chartDataLoaders';
import type { Timeframe } from '@/lib/bars/chartId';
import { utcMsToChartSec } from '@/lib/utils';
import type { PaneReplay } from './resolveLayout';
import { logicalRangeForTimes } from '@/pages/MarketView/utils/chartView';
import { shortHistoryView } from './shortHistory';
import { dailyIndex, layoutFrame, monthWindow, selectionFrame } from './layoutFrame';
import { day, isCandlePane } from './paneSeries';
import type { SelectedPeriod } from './panelHistory';
import type { usePaneBars } from './useLayoutBars';
import type { Viewport } from './useLayoutNavigation';

type Group = ReturnType<typeof usePaneBars>[number];
const ranges = [[21, 1], [63, 3], [126, 6]] as const;

export function paneAxis(group: Group, plotWidth: number, range: number | null, period: SelectedPeriod | undefined, fill = false) {
  const { history, timeframe } = group;
  const intraday = timeframe !== '1day';
  const profiles = group.panes.some(pane => pane.candle === 'volume-profile');
  const hasCandles = group.panes.some(isCandlePane);
  const dates = history?.dates;
  const available = dates?.length ?? 0;
  const { selection, start: first = -1, end: last = -1 } = period ?? {};
  // The plotted axis can include extra bars from another instrument.
  const start = selection ? dates?.indexOf(selection.from) ?? -1 : -1;
  const stop = selection ? dates?.indexOf(selection.to) ?? -1 : -1;
  const historical = start >= 0 && stop >= start && first >= 0 && last >= first;
  const rule = historical && selection ? group.onSelect?.[selection.panel] : undefined;
  const frame = rule && period && dates &&
    selectionFrame(rule, first, last, period.bars, dates, plotWidth, profiles);
  const end = frame ? frame.to + 1 : historical ? stop + 1 : available;
  const presets = intraday
    ? [50, 100, 200].map(id => ({ id, label: String(id), count: Math.min(id, available), limited: available < id }))
    : ranges.map(([id, months]) => ({ id, label: months + 'M', ...monthWindow(dates ?? [], months) }));
  const choice = presets.find(p => p.id === range);
  const { count, right } = historical || (!choice && hasCandles)
    ? layoutFrame(plotWidth, historical ? end - start : group.sessions, end, historical, profiles, timeframe, fill)
    : { count: choice?.count ?? Math.min(group.sessions, available), right: hasCandles ? 2 : 0 };
  const short = !intraday && !historical && hasCandles && !profiles && count === available
    ? shortHistoryView(plotWidth, count) : null;
  const preset = short ?? (frame ? { from: frame.from, to: frame.to + 1 } : { from: end - count, to: end - 1 + right });
  return { ...group, intraday, hasCandles, historical, rule, end, available, presets, choice, preset,
    range: choice?.id ?? null, dates };
}
export type Axis = ReturnType<typeof paneAxis>;

export function replayViewport(axis: Axis, live: Viewport, symbol: string, replay?: PaneReplay | 'unmatched') {
  const { timeframe, intraday, historical, end, dates } = axis;
  const view = { ...live, end };
  if (!replay) return view;
  if (replay === 'unmatched' || !dates?.length) return { ...view, unmatched: true };
  const { window, manual, right, wallClock } = replay;
  const visible = end < dates.length ? dates.slice(0, end) : dates;
  const replayDates = intraday && wallClock
    ? visible.map(t => utcMsToChartSec(t * 1000, timezoneForSymbol(symbol))) : visible;
  const from = dailyIndex(replayDates, window[0]);
  if (!historical && right == null && Date.parse(window[1].includes('T') ? window[1] + 'Z' : window[1]) / 1000 > replayDates.at(-1)!) {
    const range = logicalRangeForTimes(replayDates, timeframe, ...window);
    if (range && from >= 0) return { from, to: range.to, manual: true, end };
  }
  const to = dailyIndex(replayDates, window[1]);
  const blank = right ?? 0;
  const last = to + blank;
  if (from < 0 || to < from || last < from) return { ...view, unmatched: true };
  // Keep sessions received since capture out of the saved right gutter.
  const restored = { manual, end: blank > 0 ? to + 1 : end };
  return last === from ? { from: from - 0.5, to: last + 0.5, ...restored } : { from, to: last, ...restored };
}

type CursorSeries = { timeframe: Timeframe; symbol: string; bars: readonly { time: number; tradeDay?: number }[] };

// Avoid formatting every minute of a long series on each mouse movement.
function atOrBefore(bars: CursorSeries['bars'], matches: (bar: CursorSeries['bars'][number]) => boolean) {
  let lo = 0, hi = bars.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (matches(bars[mid])) lo = mid + 1;
    else hi = mid;
  }
  return bars[lo - 1];
}

// An intraday cursor identifies the containing candle, never the next print
// or the last print before a gap. A daily cursor identifies a whole session.
export function linkedTime(time: number, driver: CursorSeries, target: CursorSeries) {
  if (driver.timeframe === target.timeframe) return time;
  const { bars, timeframe, symbol } = target;
  if (driver.timeframe === '1day') {
    const bar = driver.bars.find(b => b.time === time);
    if (!bar) return;
    const date = day(bar.tradeDay ?? time);
    const last = atOrBefore(bars, b => barRequestDate(symbol, b.time, 'UTC') <= date);
    if (last && barRequestDate(symbol, last.time, 'UTC') === date) return last.time;
    return;
  }
  if (timeframe === '1day') {
    const date = barRequestDate(symbol, time, 'UTC');
    return bars.findLast(b => day(b.tradeDay ?? b.time) === date)?.time;
  }
  const candle = atOrBefore(bars, b => b.time <= time);
  if (candle && time < candle.time + INTERVAL_SECONDS[timeframe]) return candle.time;
}
