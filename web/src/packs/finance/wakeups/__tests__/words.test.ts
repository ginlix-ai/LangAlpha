import { describe, it, expect } from 'vitest';
import type { TFunction } from 'i18next';
import type { Wakeup } from '@/types/wakeups';
import { nearestChipNote, wakeupsAt } from '@/pages/ChatAgent/components/wakeupLabels';
import type { WakeupPrice } from '../types';
import { armedPrice, orderOutcomeLabel, priceDistance } from '../words';

function wakeup(over: Partial<Wakeup>): Wakeup {
  return {
    wakeup_id: 'w-1', short_id: 'w_3f2a', label: null, kind: 'price', state: 'armed',
    timezone: null, cron: null, at: null, until: null, next_fire_at: null,
    fires_done: 0, fires_total: 1, ends_at: null, expires_at: null, fired_at: null,
    price: null, order: null, cancellable: true, legacy: false, created_at: '2030-01-01T00:00:00Z',
    ...over,
  };
}

describe('wakeupsAt', () => {
  const now = Date.parse('2030-01-02T00:00:00Z');

  it('reads an armed price or order wakeup past its window as lapsed or expired', () => {
    const price = wakeup({ expires_at: '2030-01-01T00:00:00Z' });
    const order = wakeup({ wakeup_id: 'o', kind: 'order', expires_at: '2030-01-01T00:00:00Z' });
    const [p, o] = wakeupsAt([price, order], now);
    expect(p).toMatchObject({ state: 'lapsed', cancellable: false });
    expect(o).toMatchObject({ state: 'expired', cancellable: false });
  });

  it('leaves one inside its window', () => {
    const list = [wakeup({ expires_at: '2030-02-01T00:00:00Z' })];
    expect(wakeupsAt(list, now)).toBe(list);
  });
});

describe('orderOutcomeLabel price', () => {
  const t = ((_key: string, o?: { price?: string }) => o?.price ?? '') as unknown as TFunction;
  const filled = { vendor_order_id: 'o1', summary: 'Buy 1 ABC', outcome: 'filled' as const, filled_qty: 1, qty: 1, avg_fill_price: 1234.5 };

  it('reports a confirmed fill even without its execution price', () => {
    expect(orderOutcomeLabel({ ...filled, avg_fill_price: null }, ((key: string) => key) as unknown as TFunction, 'en-US'))
      .toBe('chatView:chat.wakeups.orderFilledWithoutPrice');
  });

  it('prices a fill in the order currency', () => {
    expect(orderOutcomeLabel({ ...filled, currency: 'USD' }, t, 'en-US')).toBe('$1,234.50');
    expect(orderOutcomeLabel({ ...filled, currency: 'HKD' }, t, 'en-US')).toBe('HK$1,234.50');
  });

  it('falls back to a plain number without a usable currency', () => {
    expect(orderOutcomeLabel(filled, t, 'en-US')).toBe('1,234.50');
    expect(orderOutcomeLabel({ ...filled, currency: 'nope' }, t, 'en-US')).toBe('1,234.50');
  });
});

describe('orderOutcomeLabel staged ends', () => {
  const t = ((key: string) => key) as unknown as TFunction;
  const base = { vendor_order_id: 'o1', summary: 'Buy 1 ABC', filled_qty: null, qty: 1, avg_fill_price: null };

  // A lapse, a confirmation and a silent hand-off are three different ends,
  // and none of them is the failure every unnamed end used to read as.
  it.each([
    ['partial_expired', 'chatView:chat.wakeups.orderPartialExpired'],
    ['expired', 'chatView:chat.wakeups.orderExpired'],
    ['confirmed', 'chatView:chat.wakeups.orderConfirmed'],
    ['handed_off', 'chatView:chat.wakeups.orderHandedOff'],
  ] as const)('names %s in its own words', (outcome, key) => {
    expect(orderOutcomeLabel({ ...base, outcome }, t, 'en-US')).toBe(key);
  });
});

describe('priceDistance', () => {
  const reading = (kind: 'above' | 'below' | 'pct_up' | 'pct_down', level: number | null, last: number | null, armed: number | null = null) =>
    ({ kind, level, last, armed_price: armed });

  it('measures the level the monitor fires at from the price it last read', () => {
    const d = priceDistance(reading('above', 130, 125, 120));
    expect(d?.target).toBe(130);
    expect(d?.away).toBeCloseTo(0.04);
    expect(d?.progress).toBeCloseTo(0.5);
  });

  it('measures a fall as the way down to its level', () => {
    const d = priceDistance(reading('pct_down', 360.73, 424.39, 424.39));
    expect(d?.away).toBeCloseTo((424.39 - 360.73) / 424.39);
    expect(d?.progress).toBe(0);
  });

  it('reads as there once the price has crossed, and as unknown with no reading', () => {
    expect(priceDistance(reading('below', 100, 95))?.away).toBe(0);
    expect(priceDistance(reading('above', 100, null))).toBeNull();
    expect(priceDistance(reading('pct_up', null, 100))).toBeNull();
  });

  it('reads the live price over the monitor\'s, against the monitor\'s level', () => {
    const d = priceDistance(reading('above', 130, 120, 120), 125);
    expect(d?.last).toBe(125);
    expect(d?.away).toBeCloseTo(0.04);
    expect(d?.progress).toBeCloseTo(0.5);
    expect(priceDistance(reading('above', 130, null), 125)?.last).toBe(125);
    expect(priceDistance(reading('above', 130, 120), null)?.last).toBe(120);
  });
});

// Neutral placeholder tickers and made-up levels only.
function priced(symbol: string, over: Partial<WakeupPrice> = {}): WakeupPrice {
  return { symbol, kind: 'above', value: 110, pct_from: null, armed_price: null, fired_price: null, last: 100, level: 110, ...over };
}

describe('armedPrice', () => {
  it('is the price an armed price wakeup waits on, and null for any other', () => {
    const price = priced('NVDA');
    expect(armedPrice(wakeup({ price }))).toBe(price);
    expect(armedPrice(wakeup({ price, state: 'fired' }))).toBeNull();
    expect(armedPrice(wakeup({ price: null }))).toBeNull();
    expect(armedPrice(wakeup({ kind: 'at', price }))).toBeNull();
  });
});

describe("the chip's nearest price wakeup", () => {
  // Echoes the distance so the test reads which wakeup the chip names.
  const t = ((_key: string, o?: { away?: string }) => o?.away ?? '') as unknown as TFunction;
  const nearest = (items: Wakeup[], live: (symbol: string) => number | null) => nearestChipNote(items, { wakeupPrice: live }, t, 'en-US');
  const none = () => null;

  it('picks the armed price wakeup with the least way to go', () => {
    const items = [
      wakeup({ wakeup_id: 'a', price: priced('NVDA', { last: 100, level: 110 }) }),
      wakeup({ wakeup_id: 'b', price: priced('AMD', { last: 100, level: 104 }) }),
      wakeup({ wakeup_id: 'c', kind: 'at', price: null }),
    ];
    const note = nearest(items, none);
    expect(note?.text).toBe('AMD 4.0%');
    expect(note?.distance).toBeCloseTo(0.04);
  });

  it('reads each at the live price where there is one', () => {
    const items = [
      wakeup({ wakeup_id: 'a', price: priced('NVDA', { last: 100, level: 110 }) }),
      wakeup({ wakeup_id: 'b', price: priced('AMD', { last: 100, level: 104 }) }),
    ];
    const note = nearest(items, (symbol) => (symbol === 'NVDA' ? 109 : null));
    expect(note?.text).toBe('NVDA 0.9%');
    expect(note?.short).toBe('0.9%');
  });

  it('passes over one already at its level, one with no distance known, and one not armed', () => {
    const items = [
      wakeup({ wakeup_id: 'a', price: priced('NVDA', { last: 112, level: 110 }) }),
      wakeup({ wakeup_id: 'b', price: priced('AMD', { last: null, level: 110 }) }),
      wakeup({ wakeup_id: 'c', state: 'fired', price: priced('TSM') }),
    ];
    expect(nearest(items, none)).toBeNull();
  });
});
