import { PROFILE_SPACING } from './candleProfiles';
import { defaultBarsView } from '@/lib/bars/chartDataLoaders';
import { TARGET_BAR_SPACING } from '@/pages/MarketView/utils/chartConstants';
import type { SelectionRule } from './model.mjs';

// A focused window gets twice the horizontal detail of the daily overview.
export const FOCUS_SPACING = TARGET_BAR_SPACING['1day'] * 2;

// Share one session window across all panes. Studies such as drawdown and
// indexed returns need to start at the first visible candle, too.
export function layoutFrame(plotWidth: number, sessions: number, available: number, historical: boolean, profiles = false, interval = '1day', fill = false) {
  if (profiles) {
    const capacity = Math.max(3, Math.floor(plotWidth / PROFILE_SPACING) - 1);
    return { count: historical ? Math.max(sessions, Math.min(available, capacity)) : Math.min(available, sessions, capacity), right: 1 };
  }
  const barSpacing = TARGET_BAR_SPACING[interval];
  const view = defaultBarsView({
    defaultView: !fill && interval === '1day' ? 'centered' : 'fill', chartWidth: Math.max(plotWidth, barSpacing * 2), barSpacing, dataLen: available,
  });
  const capacity = available - view.from;
  // A panel can select a wider period than Auto. Keep the entire selection
  // visible. For short matches, leave earlier bars in view for context.
  if (historical && sessions > capacity) return { count: sessions, right: 2 };
  const count = Math.min(available, historical ? capacity : Math.min(sessions, capacity));
  return { count, right: Math.min(count, view.to - available) };
}

// Month buttons span calendar time. One date can occupy several positions
// on a mixed-venue axis, and the previous month can end before today's day.
export function monthWindow(dates: readonly number[], months: number) {
  if (!dates.length) return { count: 0, limited: true };
  const last = new Date(dates[dates.length - 1] * 1000);
  const year = last.getUTCFullYear();
  const month = last.getUTCMonth() - months;
  const maxDay = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
  const boundary = Date.UTC(year, month, Math.min(last.getUTCDate(), maxDay)) / 1000;
  const first = dates.findIndex(time => time >= boundary);
  return { count: dates.length - first, limited: dates[0] >= boundary + 86400 };
}

// Mixed venues can put two observations on the same chart date.
export function windowTime(seconds: number) {
  return new Date(seconds * 1000).toISOString().slice(0, 19);
}

// Legacy date-only captures still select the first observation on that day.
export function dailyIndex(dates: readonly number[], date: string) {
  if (date.includes('T')) return dates.indexOf(Date.parse(date + 'Z') / 1000);
  const start = Date.parse(date) / 1000;
  return dates.findIndex(time => time >= start && time < start + 86400);
}

// The same frame drives every pane. Keep the selected interval distinct
// from the surrounding sessions, including at either edge of history.
export function selectionFrame(rule: SelectionRule, start: number, stop: number,
  bars: readonly { time: number }[], dates: readonly number[], plotWidth: number, profiles = false) {
  // Numeric offsets count the selected symbol's sessions. Only the pixel
  // budget for Auto includes gaps reserved for other venues.
  const axis = (index: number) => dates.indexOf(bars[index].time);
  const to = axis(Math.min(bars.length - 1, stop + rule.after));
  const from = rule.before === 'auto'
    ? Math.min(axis(start), to + 2 - Math.round(plotWidth / (profiles ? PROFILE_SPACING : FOCUS_SPACING)))
    : axis(Math.max(0, start - rule.before));
  return { from: Math.max(0, from), to };
}
