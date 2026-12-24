import { validateMarketLayout } from '../../web/src/packs/finance/marketLayouts/model.mjs';
export * from '../../web/src/packs/finance/marketLayouts/model.mjs';
export const symbols = ['GOOGL', 'MSFT', 'NVDA', 'META', 'AMZN', 'QQQ', 'SPY'];
export const studies = {
  price: 'Candles',
  breakout: 'Breakout channel',
  index: 'Indexed returns',
  strength: 'Relative return',
  volume: 'Relative volume',
  drawdown: 'Drawdown',
  correlation: 'Rolling correlation',
  volatility: 'Realized volatility',
};

function assertDemo(ok, message) {
  if (!ok) throw Error(message);
}


export function validate(layout) {
  validateMarketLayout(layout);
  assertDemo(!layout.timeframe || layout.timeframe === '1day', 'The sample viewer uses daily bars.');
  assertDemo([21, 63, 126].includes(layout.sessions), 'Use 21, 63 or 126 sessions.');
  assertDemo(!('description' in layout || 'panels' in layout), 'Unsupported prototype fields.');
  for (const pane of layout.panes) {
    assertDemo(Object.hasOwn(studies, pane.study) && Object.keys(pane).every(k =>
      ['symbol', 'study', 'benchmark', 'period'].includes(k)), 'Unsupported prototype pane.');
    assertDemo(!pane.period || pane.period <= 100, 'Use a period up to 100.');
    assertDemo((pane.symbol === '$symbol' || symbols.includes(pane.symbol)) &&
      (!pane.benchmark || symbols.includes(pane.benchmark)), 'Choose a sample ticker.');
  }
  return layout;
}

export function publish(library, layout, replace = false) {
  validate(layout);
  const previous = library.find((item) => item.layout.name === layout.name);
  assertDemo(!previous || replace, 'Name already in use. Rename the layout or publish a revision.');
  assertDemo(!replace || previous, 'No published version with that name.');
  assertDemo(previous || library.length < 20, 'This prototype supports 20 layouts.');
  const version = (previous?.version ?? 0) + 1;
  const history = previous ? [previous.layout, ...previous.history].slice(0, 5) : [];
  const next = { layout, version, history };
  return previous ? library.map((item) => (item === previous ? next : item)) : [...library, next];
}

// Repeatable simulated daily bars. The common factor lets peer studies use
// correlated series while a ticker-specific path changes each comparison.
export function sampleBars(symbol) {
  const index = symbols.indexOf(symbol);
  let s = 902,
    t = 315 + index * 127;
  const out = [];
  let close = [219, 477, 144, 583, 218, 510, 607][index];
  let date = Date.UTC(2025, 0, 2);
  for (let i = 0; i < 320; i++) {
    while ([0, 6].includes(new Date(date).getUTCDay())) date += 86400000;
    const noise = () => (t = (t * 1664525 + 1013904223) >>> 0) / 4294967296 - 0.5;
    const factor = ((s = (s * 1664525 + 1013904223) >>> 0) / 4294967296 - 0.5) * 0.027;
    const open = close * (1 + noise() * 0.009);
    const impulse = (i + index * 7) % 37 === 0;
    close =
      open *
      (1 +
        factor +
        0.0006 +
        noise() * (index < 5 ? 0.032 : 0.012) +
        Math.sin(i / 6 + index) * 0.003 +
        (impulse ? 0.029 : 0));
    const high = Math.max(open, close) * (1.002 + (noise() + 0.5) * 0.008);
    const low = Math.min(open, close) * (0.998 - (noise() + 0.5) * 0.008);
    const volume = (30 + noise() * 30) * (impulse ? 2.7 : 1);
    out.push({ date: new Date(date).toISOString().slice(0, 10), open, high, low, close, volume });
    date += 86400000;
  }
  return out;
}
