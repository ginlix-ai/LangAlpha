import { validateMarketLayout, type Layout } from './model.mjs';
import pattern from './pattern.json';
import moves from './moves.json';
import timeframes from './timeframes.json';
import breakout from './breakout.json';
import pairs from './pairs.json';
import drawdown from './drawdown.json';
import volumeMap from './volume-map.json';
import opening from './opening.json';
import squeeze from './squeeze.json';
import trend from './trend.json';

export const layoutKey = (layout: Layout) => layout.name.toLowerCase().replaceAll(' ', '-');
export const examples = [pattern, moves, timeframes, breakout, pairs, drawdown, volumeMap, opening, squeeze].map(validateMarketLayout);
// Keep the original four-pane grid available to existing bookmarks.
const byKey = new Map([...examples, validateMarketLayout(trend)].map(item => [layoutKey(item), item]));
export const builtinLayout = (key: string | null) => key ? byKey.get(key) : undefined;

export function changeBenchmark(layout: Layout, previous: string, benchmark: string): Layout {
  return { ...layout, panes: layout.panes.map(pane => {
    if (pane.benchmark === previous) return { ...pane, benchmark };
    return pane.symbol === previous ? { ...pane, symbol: benchmark } : pane;
  }) };
}

export function avoidSelfComparison(layout: Layout, symbol: string) {
  if (!layout.panes.some(p => p.benchmark === symbol)) return layout;
  return changeBenchmark(layout, symbol, symbol === 'SPY' ? 'QQQ' : 'SPY');
}
