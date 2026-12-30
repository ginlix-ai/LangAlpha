import i18n from 'i18next';
import { describe, it, expect } from 'vitest';
import { CLOSE_LINE_COLOR, EXT_COLOR_OVERNIGHT, EXT_COLOR_POST, EXT_COLOR_PRE } from '../chartConstants';
import { PRICE_LINE_RESET, sessionPresentation } from '../sessionPresentation';
import type { PriceMark } from '@/lib/bars/marketSession';

const present = (priceMark: PriceMark, showRegularCloseLine = false, phase: string | null = null, snap: Record<string, unknown> | null = null, locale = 'en-US') =>
  sessionPresentation({ priceMark, showRegularCloseLine }, phase, snap as never, i18n.getFixedT(locale));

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

  it("names the line in the reader's language", () => {
    const title = (mark: PriceMark) => present(mark, false, null, null, 'zh-CN').line.title;
    expect(title({ session: null, settled: true })).toBe('收盘');
    expect(title({ session: 'post', settled: false })).toBe('盘后');
    expect(title({ session: 'post', settled: true })).toBe('盘后收盘');
    expect(present({ session: 'post', settled: false }, true, 'post', { previous_close: 100, regular_close: 101 }, 'zh-CN').closeLine?.title).toBe('收盘');
  });

  it('resets the line for a live regular-session price', () => {
    expect(present(null).line).toEqual(PRICE_LINE_RESET);
  });

  it('draws the after-hours close line at the exact regular close, else previous close plus the day\'s change', () => {
    const mark = { session: 'post', settled: false } as const;
    expect(present(mark, true, 'post', { previous_close: 200, regular_close: 189.96, regular_trading_change: -10 }).closeLine?.price).toBe(189.96);
    expect(present(mark, true, 'post', { previous_close: 200, regular_trading_change: -10 }).closeLine?.price).toBe(190);
  });

  it('draws the overnight close line at the last official close: a rolled row\'s previous close, an unrolled row\'s regular close', () => {
    const mark = { session: 'overnight', settled: false } as const;
    expect(present(mark, true, 'overnight', { price: 101.5, previous_close: 100, regular_close: 101.5 }).closeLine?.price).toBe(100);
    expect(present(mark, true, 'overnight', { price: 105, previous_close: 100, regular_close: 105, regular_trading_change: 5 }).closeLine?.price).toBe(105);
    // An after-hours head bar read in the overnight phase still takes the night's close.
    expect(present({ session: 'post', settled: true }, true, 'overnight', { price: 101.5, previous_close: 100, regular_close: 101.5 }).closeLine?.price).toBe(100);
  });

  it('draws no close line unless the session asks for one or there is a row', () => {
    expect(present({ session: 'pre', settled: false }, false, 'pre', { previous_close: 100 }).closeLine).toBeNull();
    expect(present({ session: 'post', settled: false }, true, 'post', null).closeLine).toBeNull();
  });

  it('gives a presentation that draws the same the same signature', () => {
    const snap = { previous_close: 200, regular_close: 189.96 };
    const a = present({ session: 'post', settled: false }, true, 'post', snap);
    expect(present({ session: 'post', settled: false }, true, 'post', { ...snap }).signature).toBe(a.signature);
    expect(present({ session: 'post', settled: true }, true, 'post', snap).signature).not.toBe(a.signature);
    // The words are drawn too, so a language switch draws the lines again.
    expect(present({ session: 'post', settled: false }, true, 'post', snap, 'zh-CN').signature).not.toBe(a.signature);
  });
});
