import { describe, expect, it } from 'vitest';
import { validateMarketLayout } from '../model.mjs';
import { heikinAshi, visibleProfile } from '../priceDisplay';

const bars = [
  { time: 1, open: 12, high: 16, low: 10, close: 14, volume: 60 },
  { time: 2, open: 22, high: 22, low: 22, close: 22, volume: 50 },
];

describe('volume by price', () => {
  it('conserves volume, splits partial bands and puts a flat high in the last band', () => {
    const p = visibleProfile(bars, 3)!;
    expect(Array.from(p.rows)).toEqual([40, 20, 50]);
    expect(p.price).toBe(20);
    expect(p.peak).toBe(2);
  });
  it('keeps the actual price for a flat market and omits empty and missing volume', () => {
    const p = visibleProfile([bars[1]])!;
    expect(p.price).toBe(22);
    expect(Array.from(p.rows)).toEqual([50]);
    expect(visibleProfile([])).toBeNull();
    expect(visibleProfile([0, -4, NaN, null, Infinity].map(volume => ({ ...bars[0], volume })))).toBeNull();
  });
});

describe('candle presentation', () => {
  it('warms up smoothed bars before the visible window, without changing quotes', () => {
    const raw = structuredClone(bars);
    expect(heikinAshi(bars, 1)).toEqual([{ ...bars[1], low: 13, open: 13 }]);
    expect(heikinAshi(bars, 1)).toEqual(heikinAshi(bars).slice(1));
    expect(bars).toEqual(raw);
  });
  it('accepts only distinct overlays on price and breakout panes', () => {
    const validate = (style: object) => validateMarketLayout({ name: 'Test', arrangement: 'stack', sessions: 30,
      panes: [{ study: 'price', symbol: '$symbol', ...style }] });
    expect(validate({ candle: 'ohlc', volumeOverlays: ['session', 'bubbles', 'profile'] }).panes[0].candle).toBe('ohlc');
    expect(() => validate({ candle: 'renko' })).toThrow();
    expect(() => validate({ volumeOverlays: ['session', 'session'] })).toThrow();
    expect(() => validate({ study: 'drawdown', candle: 'hollow' })).toThrow();
    expect(() => validate({ volumeOverlays: ['bad'] })).toThrow();
  });
});
