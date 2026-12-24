export const candleTypes = ['standard', 'hollow', 'heikin-ashi', 'ohlc', 'volume-profile'];
export const volumeTypes = ['session', 'profile', 'bubbles'];
const timeframes = ['1min', '5min', '15min', '30min', '1hour', '4hour', '1day'];
const openingFrames = ['1min', '5min', '15min', '30min'];
export function panelIntervals(panels = []) {
  if (panels.some(p => p === 'monthly-returns' || p === 'similar-periods')) return ['1day'];
  return panels.includes('opening-range') ? openingFrames : timeframes;
}
export function openingWindows(timeframe) {
  return [5, 15, 30, 60].filter(minutes => minutes % parseInt(timeframe, 10) === 0);
}
const studies = ['price', 'breakout', 'index', 'strength', 'volume', 'drawdown', 'correlation', 'volatility', 'rsi'];
function check(ok, message) {
  if (!ok) throw Error(message);
}

function fields(value, allowed) {
  check(value && typeof value === 'object' && !Array.isArray(value), 'Expected a JSON object.');
  const extra = Object.keys(value).find((key) => !allowed.includes(key));
  check(extra === undefined, 'Unknown field: ' + extra);
}

export const isLayoutTicker = value => typeof value === 'string' && /^[A-Z0-9^][A-Z0-9.^=_:-]{0,39}$/.test(value);

function checkLayout(layout) {
  fields(layout, ['name', 'arrangement', 'sessions', 'timeframe', 'panes', 'description']);
  if ('description' in layout) check(typeof layout.description === 'string' &&
    [...layout.description].length <= 160 && !/\p{Cc}/u.test(layout.description), 'Use a one-line description of up to 160 characters.');
  check(
    typeof layout.name === 'string' &&
      layout.name.trim() === layout.name &&
      /^[\p{L}\p{N}][\p{L}\p{N} .+&()_/-]{0,37}$/u.test(layout.name),
    'Use a name of 1–38 characters starting with a letter or number.',
  );
  check(['stack', 'grid'].includes(layout.arrangement), 'Choose stack or grid.');
  if ('timeframe' in layout) check(timeframes.includes(layout.timeframe),
    'Choose a supported chart timeframe.');
  check(Number.isInteger(layout.sessions) && layout.sessions >= 10 && layout.sessions <= 1260,
    'Choose 10 to 1260 bars.');
  check(Array.isArray(layout.panes) && layout.panes.length > 0 && layout.panes.length <= 4, 'Use 1–4 panes.');
  layout.panes.forEach((pane, i) => {
    const prefix = 'Pane ' + (i + 1) + ': ';
    fields(pane, ['study', 'symbol', 'period', 'benchmark', 'ma', 'candle', 'volumeOverlays', 'draw', 'timeframe', 'profileRange']);
    if ('timeframe' in pane) check(timeframes.includes(pane.timeframe), prefix + 'choose a supported chart timeframe.');
    if ('profileRange' in pane) check(['price', 'breakout'].includes(pane.study) &&
      ['visible', 'previous'].includes(pane.profileRange), prefix + 'Choose visible or previous volume profile.');
    if ('draw' in pane || 'candle' in pane || 'volumeOverlays' in pane) {
      check(['price', 'breakout'].includes(pane.study), prefix + 'Candle types, drawings and volume overlays require a price or breakout pane.');
      if ('draw' in pane) check(typeof pane.draw === 'string' && [...pane.draw].length > 0 && [...pane.draw].length <= 16000,
        prefix + 'Use a draw function body of 1–16000 characters.');
      if ('candle' in pane) check(candleTypes.includes(pane.candle), prefix + 'Choose ' + candleTypes.join(', ') + '.');
      const v = pane.volumeOverlays;
      if ('volumeOverlays' in pane) check(Array.isArray(v) && v.every(t => volumeTypes.includes(t)) && new Set(v).size === v.length,
        prefix + 'Choose distinct volume overlays from ' + volumeTypes.join(', ') + '.');
    }
    if ('ma' in pane) check(['price', 'breakout'].includes(pane.study) && Array.isArray(pane.ma) &&
      pane.ma.length >= 1 && pane.ma.length <= 4 && new Set(pane.ma).size === pane.ma.length &&
      pane.ma.every(n => Number.isInteger(n) && n >= 3 && n <= 200),
      prefix + 'choose 1–4 distinct moving averages from 3 to 200 on a price or breakout pane.');
    check(
      studies.includes(pane.study),
      prefix + 'unsupported study.',
    );
    check(
      pane.symbol === '$symbol' || isLayoutTicker(pane.symbol),
      prefix + 'choose $symbol or a supported ticker.',
    );
    if (needsPeriod(pane.study)) {
      check(
        Number.isInteger(pane.period) && pane.period >= 3 && pane.period <= 200,
        prefix + 'period must be an integer from 3 to 200.',
      );
    } else check(pane.period === undefined, prefix + 'remove unused period.');
    if (needsBenchmark(pane.study)) {
      check(isLayoutTicker(pane.benchmark), prefix + 'choose a benchmark ticker.');
    } else check(pane.benchmark === undefined, prefix + 'remove unused benchmark.');
  });
  return layout;
}

// The host owns frame documents, including the one that displays worker output.
export function validateMarketLayout(value) {
  if (!value || !Object.hasOwn(value, 'panels')) return checkLayout(value);
  const { panels, onSelect, openingMinutes, ...base } = value;
  const layout = checkLayout(base);
  check(
    layout.panes.some(p => ['price', 'breakout'].includes(p.study) && p.symbol === '$symbol' && !p.timeframe),
    'History panels need a price or breakout chart following the selected symbol and layout interval.',
  );
  check(Array.isArray(panels) && panels.length >= 1 && panels.length <= 2, 'Choose one or two panels.');
  const ids = panels.map(panel => {
    if (panel === 'opening-range') {
      check(openingFrames.includes(layout.timeframe) && openingWindows(layout.timeframe).includes(openingMinutes ?? 15),
        'Opening range needs 1, 5, 15 or 30 minute bars that divide the opening window evenly.');
      return panel;
    }
    if (['big-moves', 'drawdowns', 'squeezes'].includes(panel)) return panel;
    if (['similar-periods', 'monthly-returns'].includes(panel)) {
      check(!layout.timeframe || layout.timeframe === '1day', 'Similar periods and monthly returns require daily bars.');
      return panel;
    }
    fields(panel, ['id', 'title', 'render']);
    check(typeof panel.id === 'string' && /^custom-[a-z0-9-]{1,32}$/.test(panel.id) &&
      typeof panel.title === 'string' && [...panel.title].length >= 1 && [...panel.title].length <= 64 &&
      typeof panel.render === 'string' && [...panel.render].length >= 1 && [...panel.render].length <= 32000,
      'Use a custom- ID, a title of 1–64 characters and a render function body of 1–32000 characters.');
    return panel.id;
  });
  check(!ids.includes('opening-range') || !ids.includes('squeezes'), 'Choose just one price overlay panel.');
  if ('openingMinutes' in value) check(ids.includes('opening-range') && [5, 15, 30, 60].includes(openingMinutes),
    'Choose an opening range of 5, 15, 30 or 60 minutes.');
  check(new Set(ids).size === ids.length, 'Give each panel a different ID.');
  if (onSelect !== undefined) {
    fields(onSelect, ids);
    check(Object.keys(onSelect).length > 0, 'Choose a panel for onSelect.');
    for (const rule of Object.values(onSelect)) {
      fields(rule, ['before', 'after', 'opacity']);
      const validCount = n => Number.isInteger(n) && n >= 0 && n <= 252;
      check((rule.before === 'auto' || validCount(rule.before)) && validCount(rule.after),
        'Use 0–252 sessions for before and after. For adaptive earlier context set before to "auto".');
      if (rule.opacity !== undefined) {
        fields(rule.opacity, ['before', 'selected', 'after']);
        check(Object.values(rule.opacity).every(n => typeof n === 'number' && n >= 0.1 && n <= 1),
          'Set candle opacity between 0.1 and 1.');
      }
    }
  }
  return value;
}

export const needsPeriod = (key) => !['price', 'index', 'drawdown'].includes(key);
export const needsBenchmark = (key) => ['strength', 'index', 'correlation'].includes(key);

const mean = (values) => values.reduce((a, b) => a + b, 0) / values.length;
const returns = (bars) => bars.slice(1).map((bar, i) => bar.close / bars[i].close - 1);
function center(values) {
  const m = mean(values);
  return values.map((v) => v - m);
}
const dot = (a, b) => a.reduce((total, v, i) => total + v * b[i], 0);

// Reads only bars available at the cursor. All series share a session grid.
// An interactive chart can load bars before its visible baseline for panning.
export function compute(pane, selected, data, end, count, baseline = end - count, annualize = true) {
  const { study, period: n, benchmark } = pane;
  const symbol = pane.symbol === '$symbol' ? selected : pane.symbol;
  const a = data[symbol],
    b = data[benchmark],
    start = end - count;
  check(start >= (n ?? 0) && end <= a.length, 'Insufficient history.');
  let peak = 0;
  return a.slice(start, end).map((bar, offset) => {
    const i = start + offset;
    const { close } = bar;
    const change = (bars, base) => 100 * (bars[i].close / bars[base].close - 1);
    switch (study) {
      case 'price':
        return { value: close };
      case 'breakout': {
        const prev = a.slice(i - n, i);
        const upper = Math.max(...prev.map((x) => x.high)),
          lower = Math.min(...prev.map((x) => x.low));
        return { value: close, upper, lower, signal: close > upper };
      }
      case 'index':
        return { value: change(a, baseline), other: change(b, baseline) };
      case 'strength':
        return { value: change(a, i - n) - change(b, i - n) };
      case 'volume':
        return { value: bar.volume / mean(a.slice(i - n, i).map((x) => x.volume)) };
      case 'drawdown':
        peak = i === baseline ? close : Math.max(peak, close);
        return { value: 100 * (close / peak - 1) };
      case 'volatility': {
        const r = center(returns(a.slice(i - n, i + 1)));
        return { value: 100 * Math.sqrt(((annualize ? 252 : 1) * dot(r, r)) / (n - 1)) };
      }
      case 'correlation': {
        const r = center(returns(a.slice(i - n, i + 1)));
        const m = center(returns(b.slice(i - n, i + 1)));
        const denom = Math.sqrt(dot(r, r) * dot(m, m));
        return { value: denom ? dot(r, m) / denom : null };
      }
      default: throw Error('Unsupported study: ' + study);
    }
  });
}
