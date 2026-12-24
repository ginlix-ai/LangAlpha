import { describe, it, expect } from 'vitest';
import type { TFunction } from 'i18next';
import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { writeQuoteFromWs } from '@/lib/quotes/quoteWriteThrough';
import type { SnapshotData } from '@/types/market';
import { deriveStockQuote, quoteDotState, quoteSessionText, type StockQuoteInputs } from '../useStockQuoteModel';

const base: StockQuoteInputs = {
  symbol: 'AMD',
  stockInfo: null,
  realTimePrice: null,
  quoteData: null,
  snapshot: null,
  marketStatus: { providers: [] },
  wsStatus: 'disconnected',
};

const row = { symbol: 'AMD', price: 101.23, open: 100, high: 102, low: 99, change: 1.23, changePercent: 1.23, volume: 0, previousClose: 100 };

describe('deriveStockQuote', () => {
  it('keeps a missing change pair null rather than zero', () => {
    const q = deriveStockQuote({ ...base, stockInfo: { Symbol: 'AMD', Name: 'AMD', Price: 101.23 } as never });
    expect(q.price).toBe(101.23);
    expect(q.change).toBeNull();
    expect(q.changePercent).toBeNull();
    expect(q.tone).toBe('');
    expect(q.headline).toEqual({ price: 101.23, change: null, pct: null, tone: '' });
  });

  it('headlines the row price in a regular session', () => {
    const q = deriveStockQuote({
      ...base,
      marketStatus: { market: 'open', afterHours: false, earlyHours: false, providers: [] },
      realTimePrice: row,
    });
    expect(q.ext).toBeNull();
    expect(q.headline).toEqual({ price: 101.23, change: 1.23, pct: 1.23, tone: 'positive' });
  });

  it('includes the early trade in the change cell while the headline keeps the regular move', () => {
    const q = deriveStockQuote({
      ...base,
      marketStatus: { market: 'extended-hours', earlyHours: true },
      snapshot: { symbol: 'AMD', price: 95, previous_close: 100, regular_close: 95, regular_trading_change: -5,
        early_trading_change: 1.9, early_trading_change_percent: 2 },
      realTimePrice: { ...row, price: 95, change: -5, changePercent: -5 },
    });
    expect(q.headline).toMatchObject({ price: 95, pct: -5, tone: 'negative' });
    expect(q.price).toBeCloseTo(96.9);
    expect(q.changePercent).toBeCloseTo(2);
    expect(q.tone).toBe('positive');
  });

  it('headlines the settled close after hours and keeps the session move in ext', () => {
    const q = deriveStockQuote({
      ...base,
      marketStatus: { market: 'closed', afterHours: false, earlyHours: false, providers: [] },
      snapshot: { symbol: 'AMD', price: 96.5, previous_close: 100, regular_trading_change: -4, late_trading_change_percent: -1, source: 'x' },
      realTimePrice: { ...row, price: 96.5, change: -3.5, changePercent: -3.5 },
    });
    expect(q.ext?.type).toBe('post');
    expect(q.headline.price).toBe(96);
    expect(q.headline.change).toBe(-4);
    expect(q.headline.pct).toBe(-4);
    expect(q.headline.tone).toBe('negative');
  });

  it('status: a closed phase wins over a live feed, a live feed reads live, anything else delayed', () => {
    expect(deriveStockQuote({ ...base, wsStatus: 'connected', wsHasData: true, marketPhase: 'closed' }).status).toBe('closed');
    expect(deriveStockQuote({ ...base, wsStatus: 'connected', wsHasData: true, marketPhase: 'post' }).status).toBe('live');
    expect(deriveStockQuote({ ...base, marketPhase: 'closed' }).status).toBe('closed');
    expect(deriveStockQuote({ ...base, marketPhase: 'post' }).status).toBe('delayed');
    expect(deriveStockQuote({ ...base }).status).toBe('delayed');
    // Only a US equity can be live off the WS feed.
    expect(deriveStockQuote({ ...base, symbol: '0700.HK', wsStatus: 'connected', wsHasData: true }).status).toBe('delayed');
  });

  it('overnight: headlines the previous close and keeps the overnight move in ext', () => {
    const q = deriveStockQuote({
      ...base,
      marketStatus: { market: 'extended-hours', overnight: true, providers: [] },
      marketPhase: 'overnight',
      snapshot: { symbol: 'AMD', price: 102, previous_close: 100, overnight_trading_change: 2, overnight_trading_change_percent: 2, last_minute_close: 102, source: 'x' },
      realTimePrice: { ...row, price: 102, change: 2, changePercent: 2 },
    });
    expect(q.ext).toMatchObject({ type: 'overnight', label: 'Overnight', price: 102, change: 2 });
    expect(q.headline).toEqual({ price: 100, change: null, pct: null, tone: '' });
    expect(q.status).toBe('delayed');
    expect(q.phase).toBe('overnight');
  });

  it('overnight: a regular-only row keeps its close as the headline once a tick replaces its price', () => {
    // A source that stops at the regular close prices the row at it (105);
    // the night's first tick (106) is written through into the same row.
    const qc = new QueryClient();
    const key = queryKeys.quote.detail('AMD');
    qc.setQueryData(key, { symbol: 'AMD', price: 105, previous_close: 100, change: 5, change_percent: 5, regular_only: true, source: 'fmp' });
    writeQuoteFromWs(qc, 'AMD', { price: 106, change: 1, changePercent: 100 / 105, extended: true });
    const q = deriveStockQuote({
      ...base,
      marketStatus: { market: 'extended-hours', overnight: true, providers: [] },
      marketPhase: 'overnight',
      snapshot: qc.getQueryData<SnapshotData>(key)!,
      realTimePrice: { ...row, price: 106, change: 1, changePercent: 100 / 105, timestamp: Date.parse('2026-12-07T21:05:00-05:00') },
    });
    expect(q.headline).toMatchObject({ price: 105, change: 5 });
    expect(q.ext).toMatchObject({ type: 'overnight', price: 106, change: 1 });
  });

  it('overnight: an index, which never trades then, reads closed', () => {
    const q = deriveStockQuote({ ...base, symbol: '^GSPC', marketPhase: 'overnight' });
    expect(q.status).toBe('closed');
    expect(q.phase).toBe('closed');
  });

  it('carries the live tick time only when the row is a tick', () => {
    expect(deriveStockQuote({ ...base, realTimePrice: row }).tickAt).toBeNull();
    expect(deriveStockQuote({ ...base, realTimePrice: { ...row, timestamp: 1700000000000 } }).tickAt).toBe(1700000000000);
  });
});

describe('quoteDotState', () => {
  const dot = (snapshot: StockQuoteInputs['snapshot']) => quoteDotState(deriveStockQuote({ ...base, snapshot }));

  it('keeps a delay neutral and warns only on stale or short-of-close data', () => {
    expect(dot({ symbol: 'AMD', tier: 'delayed_15m' })).toBe('delayed');
    expect(dot({ symbol: 'AMD', tier: 'eod' })).toBe('delayed');
    expect(dot({ symbol: 'AMD', freshness: { label: 'stale', measured: true } })).toBe('warning');
    expect(dot({ symbol: 'AMD', freshness: { label: 'incomplete', measured: true } })).toBe('warning');
  });

  it('reads a current REST print as realtime and leaves the venue states alone', () => {
    expect(dot({ symbol: 'AMD', freshness: { label: 'live', measured: true } })).toBe('realtime');
    expect(quoteDotState(deriveStockQuote({ ...base, marketPhase: 'closed', snapshot: { symbol: 'AMD', freshness: { label: 'stale', measured: true } } }))).toBe('closed');
  });
});

describe('quoteSessionText', () => {
  const t = ((key: string) => key) as unknown as TFunction;
  it('names the overnight session, live feed or not, rather than reading Live or Delayed', () => {
    const live = deriveStockQuote({ ...base, wsStatus: 'connected', wsHasData: true, marketPhase: 'overnight' });
    expect(live.status).toBe('live');
    expect(quoteSessionText(t, live)).toBe('marketView:quote.overnight');
    expect(quoteSessionText(t, deriveStockQuote({ ...base, marketPhase: 'overnight' }))).toBe('marketView:quote.overnight');
  });
});
