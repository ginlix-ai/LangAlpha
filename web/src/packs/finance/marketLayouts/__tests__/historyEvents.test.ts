import { expect, it } from 'vitest';
import { bigMoves, drawdowns, rankedDrawdowns } from '../historyEvents';
import { avoidSelfComparison, builtinLayout, examples, layoutKey } from '../builtins';

const bars = (closes: number[]) => closes.map(close => ({ close, volume: 100 }));

it('ranks only the last 252 changes using prior volume and five subsequent sessions', () => {
  const series = bars(Array(254).fill(100));
  series[0].close = 1; // The jump at index 1 is outside the window.
  series[20] = { close: 50, volume: 350 };
  series[25].close = 110;
  series[253].close = 125;
  const ranked = bigMoves(series);
  expect(ranked.map(move => move.start)).toEqual([21, 20, 253, 25, 26]);
  expect(ranked[1]).toMatchObject({ end: 20, relativeVolume: 3.5, value: -50 });
  expect(ranked[1].following).toBeCloseTo(120);
  expect(ranked[2].following).toBeNull();
  expect(bigMoves(bars([50, 100]))[0].relativeVolume).toBeNull();
});

it('tracks the last equal high, deepest close and first recovery including long declines', () => {
  const series = bars([100, 100, 80, 90, 50, ...Array(140).fill(80), 100, 110, 105]);
  const [complete, open] = drawdowns(series);
  expect(complete).toEqual({ start: 1, trough: 4, end: 145, recovered: true, value: -50 });
  expect(open).toMatchObject({ start: 146, trough: 147, end: 147, recovered: false });
  expect(rankedDrawdowns([complete, open])).toEqual([open, complete]);
  expect(drawdowns(bars([10, 10, 20]))).toEqual([]);
});

it('offers nine layouts and keeps the old trend bookmark with a distinct benchmark', () => {
  expect(examples.map(layoutKey)).toEqual(['pattern-explorer', 'big-moves', 'three-timeframes',
    'breakout-radar', 'peer-divergence', 'drawdown-replay', 'volume-map', 'opening-range', 'squeeze-replay']);
  const legacy = builtinLayout('trend-vs-market')!;
  expect(avoidSelfComparison(legacy, 'SPY').panes.map(p => p.benchmark ?? p.symbol))
    .toEqual(['$symbol', 'QQQ', 'QQQ', 'QQQ']);
  expect(legacy.panes[1].symbol).toBe('SPY');
  const peers = builtinLayout('peer-divergence')!;
  expect(avoidSelfComparison(peers, 'MSFT').panes.every(p => p.benchmark === 'SPY')).toBe(true);
});
