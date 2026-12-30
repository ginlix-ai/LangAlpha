import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { dailyCandle, dailySource } from '../dailyCandle';

const now = Date.UTC(2026, 0, 7, 16);
const head = { time: Date.UTC(2026, 0, 7) / 1000, open: 10, high: 20, low: 6, close: 10, volume: 100 };
const first = dailySource(undefined, head, 'open', now - 100);
const quote = { requestedAt: now - 75, as_of: now - 75, price: 10, high: 20, low: 6, volume: 100 };
const corrected = dailySource(first, { ...head, high: 12, low: 8, volume: 150 }, 'open', now - 50);

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(now);
});
afterEach(() => { vi.useRealTimers(); });

it('keeps high, low and volume corrections at an unchanged close across repeated polls', () => {
  expect(dailyCandle('NVDA', corrected, quote)).toEqual(corrected.head);
  const repeated = dailySource(corrected, corrected.head, 'open', now);
  const liveTrade = { timestamp: now - 60, receivedAt: now - 60, price: 11, high: 20, low: 6 };
  expect(dailyCandle('NVDA', repeated, { ...quote, liveTrade })).toEqual({ ...corrected.head, close: 11 });
  expect(dailyCandle('NVDA', repeated, quote, { ...liveTrade, price: 19 })).toEqual(corrected.head);
});

it('only supersedes the fields a poll actually changed', () => {
  const volumeOnly = dailySource(first, { ...head, volume: 150 }, 'open', now - 50);
  const wider = { ...quote, high: 22, low: 5, price: 11 };
  expect(dailyCandle('NVDA', volumeOnly, wider)).toMatchObject({ high: 22, low: 5, close: 11, volume: 150 });
  const highOnly = dailySource(first, { ...head, high: 12 }, 'open', now - 50);
  expect(dailyCandle('NVDA', highOnly, { ...wider, volume: 140 }))
    .toMatchObject({ high: 12, low: 5, close: 11, volume: 140 });
});

it('accepts newer prints without restoring old snapshot volume, then accepts a fresh snapshot', () => {
  const tick = { timestamp: now - 20, receivedAt: now - 20, price: 13, high: 14, low: 7 };
  expect(dailyCandle('NVDA', corrected, quote, tick)).toMatchObject({ high: 14, low: 7, close: 13, volume: 150 });
  const fresh = { ...quote, requestedAt: now - 10, as_of: now - 10, high: 15, low: 7, price: 14, volume: 180 };
  expect(dailyCandle('NVDA', corrected, fresh, tick)).toMatchObject({ high: 15, low: 7, close: 14, volume: 180 });
});

it('keeps the latest snapshot range when the next minute trades inside it', () => {
  const fresh = { ...quote, requestedAt: now - 30, as_of: now - 30, high: 15, low: 7, volume: 180 };
  const tick = { timestamp: now, receivedAt: now, price: 11, high: 13, low: 9 };
  expect(dailyCandle('NVDA', corrected, fresh, tick)).toMatchObject({ high: 15, low: 7, close: 11, volume: 180 });
});

it('retains snapshot volume and range across a close-only poll, even with an obsolete tick', () => {
  const next = dailySource(first, { ...head, close: 11 }, 'open', now - 50);
  const snapshot = { ...quote, volume: 140, high: 23, low: 5 };
  expect(dailyCandle('NVDA', next, snapshot)).toMatchObject({ close: 11, high: 23, low: 5, volume: 140 });
  const stale = { timestamp: now - 60, receivedAt: now - 60, price: 19 };
  const fresh = { ...snapshot, requestedAt: now, price: 12 };
  expect(dailyCandle('NVDA', next, fresh, stale)).toMatchObject({ close: 12, volume: 140 });
  expect(dailyCandle('NVDA', next, { ...fresh, liveTrade: stale, price: 19, snapshotPrice: 12 }))
    .toMatchObject({ close: 12, volume: 140 });
});

it('keeps minute highs and lows until a poll corrects each field independently', () => {
  const tick = { price: 11, timestamp: now, receivedAt: now, high: 14, low: 7 };
  const prior = { bar: { ...corrected.head, high: 16, low: 6 }, source: corrected };
  expect(dailyCandle('NVDA', corrected, null, tick, prior)).toMatchObject({ high: 16, low: 6 });
  const next = dailySource(corrected, { ...corrected.head, high: 13 }, 'open', now - 1);
  expect(dailyCandle('NVDA', next, null, tick, prior)).toMatchObject({ high: 14, low: 6 });
});

it('retains live extremes when a close correction makes the last print obsolete', () => {
  const tick = { price: 11, timestamp: now - 30, receivedAt: now - 30, high: 16, low: 6 };
  const prior = { bar: dailyCandle('NVDA', corrected, null, tick), source: corrected };
  const next = dailySource(corrected, { ...corrected.head, close: 12 }, 'open', now - 20);
  const older = { ...quote, high: 12, low: 8, requestedAt: now - 40 };
  for (const snapshot of [null, older]) {
    expect(dailyCandle('NVDA', next, snapshot, tick, prior)).toMatchObject({ high: 16, low: 6, close: 12 });
  }
  const revised = dailySource(next, { ...next.head, high: 13 }, 'open', now);
  expect(dailyCandle('NVDA', revised, null, tick, prior)).toMatchObject({ high: 13, low: 6, close: 12 });
});

it.each([1, 16])('folds only the current UTC session at %i:00 UTC and keeps its display timestamp', hour => {
  const midnight = Date.UTC(2026, 0, 7);
  const stamp = midnight + hour * 3600000;
  vi.setSystemTime(stamp);
  const btc = { ...head, time: head.time - 5 * 3600, tradeDay: head.time };
  const source = dailySource(undefined, btc, 'open', stamp - 100);
  const snapshot = { as_of: stamp, requestedAt: stamp, price: 12 };
  expect(dailyCandle('BTC-USD', source, snapshot)).toEqual({ ...btc, close: 12 });
  const tick = (timestamp: number) => ({ timestamp, price: 13, receivedAt: stamp });
  expect(dailyCandle('BTC-USD', source, null, tick(stamp))).toEqual({ ...btc, close: 13 });
  expect(dailyCandle('BTC-USD', source, null, tick(midnight - 1))).toBe(btc);
  expect(dailyCandle('BTC-USD', source, null, tick(midnight + 86400000))).toBe(btc);
  expect(dailyCandle('BTC-USD', { ...source, phase: 'closed' }, snapshot)).toBe(btc);
  vi.setSystemTime(midnight + 86400000);
  expect(dailyCandle('BTC-USD', source, snapshot)).toBe(btc);
});

it.each([
  ['corn on Monday morning, its bar still dated Sunday', 'ZCUSX', '2026-12-06', '2026-12-07T09:35:00-05:00'],
  ['gold in the evening, its bar dated the next day', 'GCUSD', '2026-12-09', '2026-12-08T20:30:00-05:00'],
])('moves the forming candle of %s', (_, symbol, day, at) => {
  const ms = Date.parse(at);
  vi.setSystemTime(ms);
  const source = dailySource(undefined, { ...head, time: Date.parse(`${day}T00:00:00Z`) / 1000 }, 'open', ms - 100);
  expect(dailyCandle(symbol, source, { ...quote, requestedAt: ms, as_of: ms - 60_000, price: 11 }).close).toBe(11);
  expect(dailyCandle(symbol, source, { ...quote, requestedAt: ms, as_of: ms - 86_400_000 * 2, price: 11 }).close).toBe(10);
});
