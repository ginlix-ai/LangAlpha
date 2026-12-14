import { describe, it, expect } from 'vitest';
import { readDrawing } from '../drawings';
import { validateMarketLayout } from '../model.mjs';

describe('price drawings', () => {
  it('keeps only typed price coordinates and candle colors', () => {
    const drawing = readDrawing({ commands: [
      ['paint', 0, '#3388FF'], ['mark', 1, 25, '#3388FF', 'Gap'],
      ['line', 0, 20, 1, 25, '#3388FF', 1.5], ['zone', 0, 18, 1, 21, '#3388FF'],
    ] }, 2);
    expect(drawing.colors.get(0)).toBe('#3388FF');
    expect(drawing.shapes.map(s => s.type)).toEqual(['mark', 'line', 'zone']);
  });
  it('rejects malformed worker results, invalid indices and unbounded labels', () => {
    for (const cmd of [null, ['paint', 1, '#ffffff'], ['paint', 0, 'inherit'], ['mark', 0, NaN, '#ffffff', ''],
      ['line', 0, 1, 0, 2, '#ffffff', 99], ['mark', 0, 1, '#ffffff', 'x'.repeat(33)], ['unknown', 0]]) {
      expect(() => readDrawing({ commands: [cmd] }, 1)).toThrow();
    }
    expect(() => readDrawing({ commands: Array(6001).fill(['paint', 0, '#ffffff']) }, 1)).toThrow();
  });
  it('validates programs on price panes without running them', () => {
    const check = (draw: unknown, study = 'price') => validateMarketLayout({
      name: 'Draw', arrangement: 'stack', sessions: 120, panes: [{ symbol: '$symbol', study, draw }],
    });
    expect(check('throw Error()').panes[0].draw).toBe('throw Error()');
    for (const bad of ['', 'x'.repeat(16001), [], 3, null]) expect(() => check(bad)).toThrow();
    expect(() => check('paint(0,"#FFFFFF")', 'drawdown')).toThrow();
  });
});
