import { describe, expect, it } from 'vitest';
import { buildProfiles, candleProfile } from '../candleProfiles';
import { layoutFrame } from '../layoutFrame';

const bar = (time: number, low: number, volume = 100, high = low) =>
  ({ time, open: low, high, low, close: high, volume });

describe('per-candle volume profiles', () => {
  it('expands the value area into the heavier neighboring band until it covers 70%', () => {
    const p = candleProfile([bar(1, 0, 10), bar(2, 19, 20), bar(3, 20, 40), bar(4, 21, 30), bar(5, 40, 1)])!;
    expect([p.first, p.last, p.peak]).toEqual([19, 21, 20]);
    expect(p.rows.reduce((a, b) => a + b)).toBe(101);
    expect(candleProfile([bar(1, 0), bar(2, 0)])).toMatchObject({ first: 0, last: 0, price: 0 });
  });
  it('matches actual hour starts, leaving missing hours and insufficient detail blank', () => {
    const parents = [1800, 9000, 12600].map(t => bar(t, 0, 100, 10));
    const parts = [bar(1800, 4), bar(5340, 4), bar(5400, 10, 10000), bar(9000, 3), bar(12600, 8), bar(12660, 8)];
    const result = buildProfiles(parents, parts, '1hour', 'NVDA');
    expect([...result.values()].map(p => p.price)).toEqual([4, 8]);
    expect(result.has(9000)).toBe(false);
    expect(buildProfiles(parents, [], '1hour', 'NVDA').size).toBe(0);
  });
  it.each([
    ['2026-03-08', 5, 25], ['2026-11-01', 4, 23],
  ] as const)('ends a UTC profile at the next midnight across the clock change on %s', (date, offset, hours) => {
    const tradeDay = Date.parse(date) / 1000;
    const time = tradeDay - offset * 3600;
    const end = time + hours * 3600;
    const profile = buildProfiles([{ ...bar(time, 0, 100, 10), tradeDay }], [
      bar(time, 4), bar(end - 300, 4), bar(end, 8, 5000),
    ], '1day', 'BTC-USD').get(time);
    expect(profile?.rows.reduce((sum, volume) => sum + volume, 0)).toBeCloseTo(200);
  });
  it('excludes US extended sessions from daily profiles and keeps each day separate', () => {
    const parents = [bar(0, 0, 100, 10), bar(86400, 0, 100, 10)];
    const result = buildProfiles(parents, [
      bar(9 * 3600, 2, 5000), bar(34200, 4), bar(34500, 4), bar(16 * 3600, 8, 6000),
      bar(86400 + 34200, 7), bar(86400 + 34500, 7),
    ], '1day', 'NVDA');
    expect([...result.values()].map(p => p.price)).toEqual([4, 7]);
  });
  it.each([
    ['2026-11-27', 200], ['2025-07-03', 200], ['2026-12-24', 200],
    ['2002-07-05', 200], ['2003-12-26', 200], ['2026-11-20', 10200],
  ] as const)('counts only regular-session volume on %s', (date, expected) => {
    const day = Date.parse(date) / 1000;
    const cutoff = day + 13 * 3600;
    const result = buildProfiles([bar(day, 0, 100, 10)], [
      bar(cutoff - 3600, 4), bar(cutoff - 300, 4), bar(cutoff, 8, 5000), bar(cutoff + 3600, 8, 5000),
    ], '1day', 'NVDA');
    expect(result.get(day)?.rows.reduce((sum, volume) => sum + volume, 0)).toBeCloseTo(expected);
  });
  it('fits wide profiles in Auto without clipping a historical selection', () => {
    expect(layoutFrame(1320, 126, 300, false, true)).toEqual({ count: 29, right: 1 });
    expect(layoutFrame(330, 21, 300, true, true).count).toBe(21);
  });
});
