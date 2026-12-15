import { onUSTradeCalendar, onUTCTradeCalendar, timezoneForSymbol } from '@/lib/bars';
import type { Timeframe } from '@/lib/bars/chartId';
import type { LayoutWindow } from '@/pages/MarketView/types/chartView';
import { isCandlePane } from './paneSeries';
import { displayStyle } from './priceDisplay';
import type { Layout } from './model.mjs';

export interface PaneReplay {
  window: [string, string];
  right?: number;
  manual: boolean;
  wallClock: boolean;
}

export interface IntervalGroup {
  timeframe: Timeframe;
  panes: Layout['panes'];
  symbols: string[];
  sessions: number;
  panels?: Layout['panels'];
  onSelect?: Layout['onSelect'];
  replayStarts: string[];
  warmup: number;
  timezone?: string;
}

// Only the original single-chart capture uses the ticker's wall clock.
// Legacy linked layouts recorded a single common viewport. Newer layouts
// carry one window per pane, even when navigation is linked.
function paneReplay(snapshot: Partial<LayoutWindow> | undefined, index: number, timeframe: Timeframe, primary: Timeframe) {
  if (!snapshot?.windows || (!snapshot.id && !snapshot.timeframes && timeframe !== primary)) return;
  const slot = snapshot.linked && !snapshot.timeframes ? 0 : index;
  const window = snapshot.windows[slot];
  if (window === undefined) return;
  if (!window || (snapshot.timeframes ? snapshot.timeframes[slot] !== timeframe : timeframe !== primary)) {
    return 'unmatched' as const;
  }
  return { window, right: snapshot.right?.[slot], manual: snapshot.manual?.[slot] ?? true, wallClock: !snapshot.id };
}

// Match ChartKit's view lookup when every pane overrides the default.
export function primaryInterval(layout: Layout) {
  const shared = layout.timeframe ?? '1day';
  return layout.panes.every(p => p.timeframe && p.timeframe !== shared) ? layout.panes[0].timeframe! : shared;
}

export function resolveLayout(layout: Layout, symbol: string, snapshot?: Partial<LayoutWindow>) {
  const shared = layout.timeframe ?? '1day';
  const intervals = layout.panes.map(p => p.timeframe ?? shared);
  const timeframes = [...new Set(intervals)];
  const primary = primaryInterval(layout);
  const groups: IntervalGroup[] = timeframes.map(timeframe => ({
    timeframe, panes: [], symbols: [], sessions: layout.sessions, replayStarts: [], warmup: 0,
    panels: timeframe === shared ? layout.panels : undefined, onSelect: layout.onSelect,
  }));
  const anchors = layout.panes.flatMap((p, i) =>
    isCandlePane(p) && p.symbol === '$symbol' && !p.timeframe ? [i] : []);
  const panes = layout.panes.map((pane, i) => {
    const timeframe = intervals[i];
    const group = timeframes.indexOf(timeframe);
    const axis = groups[group];
    const ticker = pane.symbol === '$symbol' ? symbol : pane.symbol;
    const symbols = pane.benchmark && pane.benchmark !== ticker ? [ticker, pane.benchmark] : [ticker];
    const replay = paneReplay(snapshot, i, timeframe, primary);
    const spec = displayStyle(pane, timeframe);
    axis.panes.push(spec);
    axis.warmup = Math.max(axis.warmup, pane.period ?? 0, ...pane.ma ?? []);
    for (const s of symbols) if (!axis.symbols.includes(s)) axis.symbols.push(s);
    if (replay && replay !== 'unmatched') axis.replayStarts.push(replay.window[0]);
    const locked = !!layout.panels && anchors.length === 1 && anchors[0] === i;
    return { spec, timeframe, group, ticker, symbols, replay, locked };
  });
  // Intraday data always uses UTC instants. Only the label zone depends on the venue mix.
  for (const group of groups) {
    if (group.timeframe === '1day') continue;
    const zones = new Set(group.symbols.map(s => onUTCTradeCalendar(s) ? 'UTC' : timezoneForSymbol(s)));
    group.timezone = zones.size === 1 ? [...zones][0] : 'UTC';
  }
  const symbols = [...new Set(groups.flatMap(g => g.symbols))];
  const pins = symbols.filter(s => s !== symbol && onUSTradeCalendar(s));
  const primaryGroup = timeframes.indexOf(primary);
  const first = intervals.indexOf(primary);
  return { symbol, pins, shared, primary, primaryGroup, groups, panes, intervals, anchor: anchors[0] ?? -1,
    followsDefault: layout.panes.some(p => !p.timeframe),
    primaryPane: (active: number) => intervals[active] === primary ? active : first };
}

export type ResolvedLayout = ReturnType<typeof resolveLayout>;
