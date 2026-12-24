import { onUTCTradeCalendar, timezoneForSymbol } from '@/lib/bars';
import type { Timeframe } from '@/lib/bars/chartId';
import type { ChartBar } from '@/lib/bars/marketProtocol';
import { bigMoves, drawdowns, rankedDrawdowns } from './historyEvents';
import type { Layout, PanelId, Selection } from './model.mjs';
import { day, session } from './paneSeries';
import { openingStudy, squeezeStudy, type RangeStudy } from './rangeStudies';

export type EventRows = ReturnType<typeof bigMoves | typeof drawdowns> | RangeStudy['events'];
export type ChartFocus = Selection & { trough?: number };

export function panelHistory(panels: Layout['panels'], bars: ChartBar[] | undefined, full: ChartBar[] | undefined,
  symbol: string, timeframe: Timeframe, minutes: number) {
  if (!panels?.length || !bars?.length) return;
  const rows: Partial<Record<PanelId, EventRows>> = {};
  // Drawdowns rank the entire loaded history. Other panels keep their
  // original date window when the user scrolls into older chart pages.
  const barsFor = (id: PanelId) => id === 'drawdowns' && full ? full : bars;
  const episodes = panels.includes('drawdowns') ? drawdowns(barsFor('drawdowns')) : undefined;
  if (episodes) rows.drawdowns = rankedDrawdowns(episodes);
  if (panels.includes('big-moves')) rows['big-moves'] = bigMoves(bars);

  // Overlays use older bars for warmup. Their event indices address the panel.
  let study: RangeStudy | undefined;
  if (full) {
    const offset = full.length - bars.length;
    if (panels.includes('squeezes')) study = squeezeStudy(full, offset);
    if (panels.includes('opening-range')) study = openingStudy(full, symbol,
      onUTCTradeCalendar(symbol) ? 'UTC' : timezoneForSymbol(symbol), minutes, offset, timeframe);
    if (study) rows[study.kind] = study.events.slice(0, 5);
  }
  return { barsFor, rows, episodes, study };
}

// Rebuild live and replayed periods from the same session calendar.
export function calendarSelection(requested: Selection, bars: readonly { time: number; tradeDay?: number; close?: number }[]): Selection | null {
  if (requested.panel === 'monthly-returns') {
    // The tile covers the whole month and needs a previous close.
    // A rebuild may remove the first session. Never infer a UTC month
    // from the previous evening's chart coordinate if both anchors vanished.
    const anchor = bars.find(bar => bar.time === requested.from || bar.time === requested.to);
    if (!anchor && bars[0]?.tradeDay != null) return null;
    const month = new Date((anchor?.tradeDay ?? requested.from) * 1000);
    month.setUTCDate(1);
    month.setUTCHours(0, 0, 0, 0);
    const first = month.getTime() / 1000;
    const next = month.setUTCMonth(month.getUTCMonth() + 1) / 1000;
    const start = bars.findIndex(bar => session(bar) >= first);
    if (start <= 0 || bars[start - 1].close === 0 || session(bars[start]) >= next) return null;
    let end = start;
    while (end + 1 < bars.length && session(bars[end + 1]) < next) end++;
    return { ...requested, from: bars[start].time, to: bars[end].time };
  }
  if (requested.panel === 'similar-periods') {
    // Older snapshots only stored the endpoints, including the ten-day outcome.
    let match = requested.match;
    if (!match) {
      const start = bars.findIndex(bar => bar.time === requested.from);
      const end = bars.findIndex(bar => bar.time === requested.to);
      if (start < 0 || end < start + 10) return null;
      match = { time: bars[end - 10].time, length: end - start - 10 };
    }
    const { time, length } = match;
    const index = bars.findIndex(bar => bar.time === time);
    if (![10, 20, 40].includes(length) || index < length || bars[index].close === 0 || index + 10 >= bars.length - 1 - length) return null;
    return { ...requested, match, from: bars[index - length].time, to: bars[index + 10].time };
  }
  return requested;
}

// A live episode and a replay share one anchor. Keep marker metadata out of the saved selection.
export function selectedPeriod(requested: Selection | null, history: ReturnType<typeof panelHistory>, timezone?: string) {
  if (!requested || !history) return;
  const { episodes, study } = history;
  const bars = history.barsFor(requested.panel);
  const resolved = calendarSelection(requested, bars);
  if (!resolved) return;
  const last = bars.findIndex(bar => bar.time === resolved.to);
  // Older bars can extend a compression backwards without moving its release.
  const release = resolved.panel === 'squeezes' && study?.kind === 'squeezes'
    ? study.events.find(e => e.end === last) : undefined;
  const first = release?.start ?? bars.findIndex(bar => bar.time === resolved.from);
  const selection = release && bars[first].time !== resolved.from ? { ...resolved, from: bars[first].time } : resolved;
  const stamp = (i: number) => day(bars[i].tradeDay ?? bars[i].time, undefined, timezone);
  const period = (end: number, measure: string, baseline: number | undefined, details = {}, trough?: number) => {
    const range = end >= 0 && bars[end].time !== selection.to ? { ...selection, to: bars[end].time } : selection;
    const focus: ChartFocus = trough == null ? range : { ...range, trough };
    // Custom panels keep their accepted dates across a temporary history gap.
    const context = first >= 0 && end >= first ? {
      panel: range.panel, from: stamp(first), to: stamp(end), close: bars[end].close, ...details, measure,
      returnPct: baseline ? 100 * (bars[end].close / baseline - 1) : undefined,
    } : undefined;
    return { selection: range, bars, start: first, end, focus, context };
  };

  const close = bars[first]?.close;
  const previous = bars[first - 1]?.close;
  const measure = 'close-to-close return';
  switch (selection.panel) {
    case 'drawdowns': {
      const episode = episodes?.find(e => e.start === first);
      if (!episode) return;
      const { end, trough, recovered, value } = episode;
      return period(end, measure, close, {
        depthPct: value, trough: stamp(trough),
        [timezone ? 'declineBars' : 'declineSessions']: trough - first,
        [timezone ? 'recoveryBars' : 'recoverySessions']: recovered ? end - trough : null,
      }, bars[trough].time);
    }
    case 'opening-range': {
      const opening = study?.kind === 'opening-range' && study.events.find(e => e.start === first);
      if (!opening) return;
      return period(opening.end, 'return from open', bars[first].open, { opening });
    }
    case 'squeezes': {
      if (!release) return;
      return period(last, measure, close, { forwardReturnsPct5_10_20: release.returns });
    }
    case 'big-moves': return period(last, timezone ? 'bar return' : 'daily return', previous);
    case 'monthly-returns': return period(last, 'month return', previous);
    case 'similar-periods': return period(last, 'historical following 10 sessions', bars[last - 10]?.close);
    default: return period(last, measure, close);
  }
}

export type SelectedPeriod = NonNullable<ReturnType<typeof selectedPeriod>>;
