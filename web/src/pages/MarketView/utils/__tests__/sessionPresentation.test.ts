import { describe, it, expect } from 'vitest';
import { CLOSE_LINE_COLOR, EXT_COLOR_OVERNIGHT, EXT_COLOR_POST, EXT_COLOR_PRE } from '../chartConstants';
import { PRICE_LINE_RESET, priceMarkKey, sessionPresentation } from '../sessionPresentation';
import type { PriceMark } from '@/lib/bars/marketSession';

const present = (priceMark: PriceMark, showRegularCloseLine = false, phase: string | null = null, snap: Record<string, unknown> | null = null) =>
  sessionPresentation({ priceMark, showRegularCloseLine }, phase, snap as never);

describe('sessionPresentation', () => {
  it('colours live extended tape by its session', () => {
    expect(present({ session: 'pre', settled: false }).line).toEqual({ priceLineColor: EXT_COLOR_PRE, title: 'Pre' });
    expect(present({ session: 'post', settled: false }).line).toEqual({ priceLineColor: EXT_COLOR_POST, title: 'After' });
    expect(present({ session: 'overnight', settled: false }).line).toEqual({ priceLineColor: EXT_COLOR_OVERNIGHT, title: 'Overnight' });
  });

  it('greys a settled head bar and names which tape ended there', () => {
    expect(present({ session: null, settled: true }).line).toEqual({ priceLineColor: CLOSE_LINE_COLOR, title: 'Close' });
    expect(present({ session: 'pre', settled: true }).line).toEqual({ priceLineColor: CLOSE_LINE_COLOR, title: 'PM Close' });
    expect(present({ session: 'post', settled: true }).line).toEqual({ priceLineColor: CLOSE_LINE_COLOR, title: 'AH Close' });
    expect(present({ session: 'overnight', settled: true }).line).toEqual({ priceLineColor: CLOSE_LINE_COLOR, title: 'ON Close' });
  });

  it('resets the line for a live regular-session price', () => {
    expect(present(null).line).toEqual(PRICE_LINE_RESET);
  });

  it('draws the after-hours close line at the exact regular close, else previous close plus the day\'s change', () => {
    const mark = { session: 'post', settled: false } as const;
    expect(present(mark, true, 'post', { previous_close: 200, regular_close: 189.96, regular_trading_change: -10 }).closePrice).toBe(189.96);
    expect(present(mark, true, 'post', { previous_close: 200, regular_trading_change: -10 }).closePrice).toBe(190);
  });

  it('draws the overnight close line at the last official close: a rolled row\'s previous close, an unrolled row\'s regular close', () => {
    const mark = { session: 'overnight', settled: false } as const;
    expect(present(mark, true, 'overnight', { price: 101.5, previous_close: 100, regular_close: 101.5 }).closePrice).toBe(100);
    expect(present(mark, true, 'overnight', { price: 105, previous_close: 100, regular_close: 105, regular_trading_change: 5 }).closePrice).toBe(105);
    // An after-hours head bar read in the overnight phase still takes the night's close.
    expect(present({ session: 'post', settled: true }, true, 'overnight', { price: 101.5, previous_close: 100, regular_close: 101.5 }).closePrice).toBe(100);
  });

  it('draws no close line unless the session asks for one or there is a row', () => {
    expect(present({ session: 'pre', settled: false }, false, 'pre', { previous_close: 100 }).closePrice).toBeNull();
    expect(present({ session: 'post', settled: false }, true, 'post', null).closePrice).toBeNull();
  });

  it('gives a presentation that draws the same the same signature', () => {
    const snap = { previous_close: 200, regular_close: 189.96 };
    const a = present({ session: 'post', settled: false }, true, 'post', snap);
    expect(present({ session: 'post', settled: false }, true, 'post', { ...snap }).signature).toBe(a.signature);
    expect(present({ session: 'post', settled: true }, true, 'post', snap).signature).not.toBe(a.signature);
    expect(priceMarkKey(null)).not.toBe(priceMarkKey({ session: null, settled: true }));
  });
});
