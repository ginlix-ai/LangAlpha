// @vitest-environment node
/**
 * The one split of a quote row into its last official close and the extended
 * session's move. Rows are written as the snapshot sends them and read
 * through `sessionFields`, as the app reads them. Fabricated numbers only.
 */
import { describe, it, expect } from 'vitest';
import { sessionFields } from '@/lib/quotes/quoteAdapters';
import { sessionOfMarketStatus, splitSession } from '../sessionSplit';

const night = (row: Record<string, unknown>, opts: Parameters<typeof splitSession>[2] = {}) =>
  splitSession(sessionFields(row), 'overnight', opts);

describe('splitSession overnight', () => {
  // After 21:00 the row is the coming trade date's: its previous close is
  // the evening's regular close, as in pre-market.
  const nightMs = Date.parse('2026-12-08T03:30:00Z'); // 22:30 New York, Monday
  const eveningMs = Date.parse('2026-12-08T00:59:00Z'); // 19:59 New York, Monday
  const lastNightMs = Date.parse('2026-12-07T07:00:00Z'); // 02:00 New York, Monday
  const tonight = { now: nightMs };

  it('headlines the previous close with no change, the overnight move off it apart', () => {
    // A rolled row's regular close is its own price, the night's print.
    const row = { price: 101.5, regular_close: 101.5, previous_close: 100, overnight_trading_change_percent: 1.5, overnight_trading_change: 1.5, last_minute_close: 101.5 };
    const { headline, ext } = night(row);
    expect(headline).toEqual({ price: 100, change: null, pct: null });
    expect(ext).toMatchObject({ type: 'overnight', price: 101.5 });
    expect(ext!.pct).toBeCloseTo(1.5, 6);
  });

  it('prices the night by the row\'s own move, not a last minute left from the evening', () => {
    // Odd lots alone traded tonight: they move the row's figures and print
    // no minute, so the last minute is still the after-hours one.
    const row = { previous_close: 1000, overnight_trading_change: 1.5, overnight_trading_change_percent: 0.15, last_minute_close: 1004, last_trade_at: nightMs };
    const { ext } = night(row, tonight);
    expect(ext).toMatchObject({ type: 'overnight', price: 1001.5, change: 1.5 });
    expect(ext!.pct).toBeCloseTo(0.15, 6);
    // A live tick is tonight's print and still leads.
    expect(night(row, { livePrice: 1002, ...tonight }).ext).toMatchObject({ price: 1002, change: 2 });
  });

  it('without overnight fields, measures a live tick off the previous close', () => {
    const row = { previous_close: 100, late_trading_change_percent: 3, as_of: eveningMs };
    const { headline, ext } = night(row, { livePrice: 99, ...tonight });
    expect(headline!.price).toBe(100);
    expect(ext).toMatchObject({ type: 'overnight', price: 99, change: -1 });
    expect(ext!.pct).toBeCloseTo(-1, 6);
  });

  it('without overnight fields, measures a trade made tonight off the previous close, at its own price', () => {
    // An odd lot tonight leaves the last minute at the evening's after-hours close.
    const row = { previous_close: 100, last_minute_close: 103, last_trade_price: 102, last_trade_at: nightMs };
    expect(night(row, tonight).ext).toMatchObject({ type: 'overnight', price: 102, change: 2 });
    // A row that does not carry the trade's price splits nothing rather than read the minute.
    expect(night({ previous_close: 100, last_minute_close: 103, last_trade_at: nightMs }, tonight).ext).toBeNull();
  });

  it('reads a quote update in the night as no overnight print: only a trade time says one traded', () => {
    // as_of is the latest of the trade, quote and update stamps.
    const row = { previous_close: 100, last_minute_close: 103, last_trade_price: 103, as_of: nightMs };
    expect(night(row, tonight).ext).toBeNull();
    expect(night({ ...row, last_trade_at: eveningMs }, tonight).ext).toBeNull();
  });

  it('reads a trade from a past night as no print tonight', () => {
    // A thin name whose last trade was in the small hours of the night before.
    const row = { previous_close: 100, last_trade_price: 103, last_trade_at: lastNightMs };
    expect(night(row, tonight).ext).toBeNull();
    // Read that same night, it was the night's print.
    expect(night(row, { now: lastNightMs + 60_000 }).ext).toMatchObject({ type: 'overnight', price: 103 });
  });

  it('reads an unrolled row by its regular close: the day\'s move in the headline, the night\'s off that close', () => {
    // A row that still describes the day that just traded: previous close
    // is the close before that day, and it carries the day's own change.
    const row = { previousClose: 100, regularClose: 105, regularTradingChange: 5 };
    const { headline, ext } = splitSession(row, 'overnight', { livePrice: 106 });
    expect(headline).toEqual({ price: 105, change: 5, pct: 5 });
    expect(ext).toMatchObject({ type: 'overnight', price: 106, change: 1 });
    expect(ext!.pct).toBeCloseTo(100 / 105, 6);
  });

  it('reads a regular-only row by its own price, which is its regular close', () => {
    const row = { price: 105, previous_close: 100, regular_only: true };
    const { headline, ext } = night(row, { livePrice: 106 });
    expect(headline).toEqual({ price: 105, change: 5, pct: 5 });
    expect(ext).toMatchObject({ type: 'overnight', price: 106, change: 1 });
    // With no tick, nothing printed overnight.
    expect(night(row).ext).toBeNull();
  });

  it('splits nothing for a name with no print since the evening, never falling back to its after-hours move', () => {
    const row = { previous_close: 100, last_minute_close: 103, late_trading_change_percent: 3, as_of: eveningMs };
    expect(night(row, tonight).ext).toBeNull();
  });

  it('reads a row as unrolled when it quotes the regular session alone or still carries the day\'s change', () => {
    // An unrolled row's headline carries the day's change; a rolled one's carries none.
    expect(night({ previous_close: 100, regular_close: 105, regular_trading_change: 5 }).headline!.change).toBe(5);
    // Unrolled with no close of its own: it names none, rather than the rolled reading's previous close.
    expect(night({ previous_close: 100, regular_only: true }).headline).toBeNull();
    expect(night({ previous_close: 100, regular_close: 101.5 }).headline!.change).toBeNull();
    expect(splitSession(null, 'overnight')).toEqual({ headline: null, ext: null });
  });

  it('anchors a rolled row on its previous close and an unrolled one on its regular close', () => {
    // The chart's dashed close line reads this.
    expect(night({ price: 101.5, previous_close: 100, regular_close: 101.5 }).headline!.price).toBe(100);
    expect(night({ price: 105, previous_close: 100, regular_close: 105, regular_trading_change: 5 }).headline!.price).toBe(105);
    expect(splitSession({ previousClose: 100, regularTradingChange: 5.2 }, 'overnight').headline!.price).toBeCloseTo(105.2, 6);
    expect(night({ price: 105, previous_close: 100, regular_only: true }).headline!.price).toBe(105);
  });
});

describe('splitSession pre-market', () => {
  const pre = (row: Record<string, unknown>, opts: Parameters<typeof splitSession>[2] = {}) =>
    splitSession(sessionFields(row), 'pre', opts);

  it('leads a rolled row with its previous close and no change, the early move off it', () => {
    const { headline, ext } = pre({ previous_close: 105, early_trading_change_percent: 1, last_minute_close: 106.05 });
    expect(headline).toEqual({ price: 105, change: null, pct: null });
    expect(ext).toMatchObject({ type: 'pre', price: 106.05 });
    expect(ext!.change).toBeCloseTo(1.05, 6);
  });

  it('leads an unrolled row with its regular close and the day\'s change, not the close before last', () => {
    // The vendor has not rolled it: previous close is two sessions back.
    const row = { previous_close: 100, regular_close: 105, regular_trading_change: 5 };
    expect(pre(row)).toEqual({ headline: { price: 105, change: 5, pct: 5 }, ext: null });
    // A regular-only row reads the same by its own price.
    expect(pre({ price: 105, previous_close: 100, regular_only: true }).headline).toEqual({ price: 105, change: 5, pct: 5 });
    // An early move it carries is measured off that close.
    const { ext } = pre({ ...row, early_trading_change_percent: 1, last_minute_close: 106.05 });
    expect(ext).toMatchObject({ type: 'pre', price: 106.05 });
    expect(ext!.change).toBeCloseTo(1.05, 6);
  });

  it('keeps a known regular close when the prior day is missing', () => {
    const { headline, ext } = pre({
      source: 'yfinance', regular_close: 125.57, previous_close: null, early_trading_change: 0.14, early_trading_change_percent: 0.11149,
    }, { dayChange: { change: 0.14, pct: 0.11149 } });
    expect(headline).toEqual({ price: 125.57, change: null, pct: null });
    expect(ext?.price).toBeCloseTo(125.71);
  });

  it('does not use a rolled trade as its own close when the provider omits the previous close', () => {
    const { headline } = pre({
      source: 'langalpha-data', regular_close: 125.71, previous_close: null, early_trading_change_percent: 0.11149,
    });
    expect(headline).toBeNull();
  });

  it('makes no move of a live tick alone: at 04:00 it is the night\'s last print', () => {
    expect(pre({ previous_close: 105 }, { livePrice: 106 }).ext).toBeNull();
    expect(pre({ previous_close: 100, regular_close: 105, regular_trading_change: 5 }, { livePrice: 106 }).ext).toBeNull();
  });
});

describe('splitSession after hours', () => {
  it('makes no move of a live tick alone: just after the close it is the last regular print', () => {
    const row = { previous_close: 100, regular_close: 105, regular_trading_change: 5 };
    expect(splitSession(sessionFields(row), 'post', { livePrice: 104.99 })).toEqual({ headline: { price: 105, change: 5, pct: 5 }, ext: null });
  });

  it('falls back to the row\'s own change for a close it has nothing to measure against', () => {
    const { headline } = splitSession({ regularClose: 105 }, 'post', { dayChange: { change: 5, pct: 5 } });
    expect(headline).toEqual({ price: 105, change: 5, pct: 5 });
    // A rolled pre-open row has no change yet, whatever its own change says (the night's).
    expect(splitSession({ previousClose: 105 }, 'overnight', { dayChange: { change: 1, pct: 1 } }).headline).toEqual({ price: 105, change: null, pct: null });
  });

  it('names the regular close with its change, the move off it apart', () => {
    const row = { previous_close: 338.32, regular_close: 331.9, regular_trading_change: -6.42, last_minute_close: 330.4, late_trading_change_percent: -0.449 };
    const { headline, ext } = splitSession(sessionFields(row), 'post');
    expect(headline!.price).toBe(331.9);
    expect(headline!.change).toBeCloseTo(331.9 - 338.32, 6);
    expect(ext).toMatchObject({ type: 'post', price: 330.4 });
  });

  it('takes the row\'s own day change when it has no previous close to measure from', () => {
    const { headline } = splitSession({ regularClose: 100, regularTradingChange: 2, regularTradingChangePercent: 2.04 }, 'post');
    expect(headline).toEqual({ price: 100, change: 2, pct: 2.04 });
  });

  it('splits nothing with no session in effect', () => {
    expect(splitSession({ previousClose: 100, lateTradingChangePercent: 1 }, null)).toEqual({ headline: null, ext: null });
  });
});

describe('sessionOfMarketStatus', () => {
  it('maps a row\'s market status to its extended session, a closed venue to after-hours', () => {
    expect(sessionOfMarketStatus('overnight_trading')).toBe('overnight');
    expect(sessionOfMarketStatus('early_trading')).toBe('pre');
    expect(sessionOfMarketStatus('late_trading')).toBe('post');
    expect(sessionOfMarketStatus('closed')).toBe('post');
    expect(sessionOfMarketStatus('open')).toBeNull();
    expect(sessionOfMarketStatus(null)).toBeNull();
  });
});
