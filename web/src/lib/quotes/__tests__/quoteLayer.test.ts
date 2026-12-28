/**
 * Quote layer core contracts: coalescing batcher (one HTTP call per window,
 * per-symbol fan-out, in-flight dedup, null-for-missing) and the WS
 * write-through guard (merge live fields, never seed unwatched symbols).
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';

const { mockGetSnapshotStocks, mockGetSnapshotIndexes } = vi.hoisted(() => ({
  mockGetSnapshotStocks: vi.fn() as Mock,
  mockGetSnapshotIndexes: vi.fn() as Mock,
}));

vi.mock('@/lib/quotes/snapshotApi', () => ({
  fetchSnapshotBatch: (kind: 'stocks' | 'indexes', symbols: string[]) =>
    (kind === 'stocks' ? mockGetSnapshotStocks : mockGetSnapshotIndexes)(symbols),
}));

import { getQuoteBatcher, QuoteBatcher } from '../quoteBatcher';
import { snapshotToStockPrice } from '../quoteAdapters';
import { writeQuoteFromWs } from '../quoteWriteThrough';

describe('QuoteBatcher', () => {
  let client: QueryClient;
  let batcher: QuoteBatcher;

  beforeEach(() => {
    vi.clearAllMocks();
    client = new QueryClient();
    batcher = getQuoteBatcher(client);
  });

  afterEach(() => {
    client.clear();
  });

  it('coalesces same-window requests into one batched call and fans out per symbol', async () => {
    mockGetSnapshotStocks.mockResolvedValue({
      snapshots: [
        { symbol: 'AAPL', price: 100, change: 1 },
        { symbol: 'MSFT', price: 200, change: -2 },
      ],
    });

    const [a, m] = await Promise.all([batcher.request('AAPL'), batcher.request('msft ')]);

    expect(mockGetSnapshotStocks).toHaveBeenCalledTimes(1);
    expect(mockGetSnapshotStocks).toHaveBeenCalledWith(['AAPL', 'MSFT']);
    expect(a?.price).toBe(100);
    expect(m?.price).toBe(200);
    // Fan-out: both rows land in the shared per-symbol cache entries.
    expect(client.getQueryData(queryKeys.quote.detail('AAPL'))).toMatchObject({ price: 100 });
    expect(client.getQueryData(queryKeys.quote.detail('MSFT'))).toMatchObject({ price: 200 });
  });

  it('dedupes concurrent requests for the same symbol into one in-flight promise', async () => {
    mockGetSnapshotStocks.mockResolvedValue({ snapshots: [{ symbol: 'AAPL', price: 100 }] });

    const p1 = batcher.request('AAPL');
    const p2 = batcher.request('AAPL');
    expect(p2).toBe(p1);
    await p1;
    expect(mockGetSnapshotStocks).toHaveBeenCalledTimes(1);
  });

  it('lands a row under every spelling it answers, and warms the shown one', async () => {
    // One listing asked two ways; the backend shows it once and names both.
    mockGetSnapshotStocks.mockResolvedValue({
      snapshots: [{ symbol: '600519.SH', requested: ['600519.SS', '600519.SH'], price: 1 }],
    });

    const [ss, sh] = await Promise.all([batcher.request('600519.ss'), batcher.request('600519.SH')]);
    expect(ss?.symbol).toBe('600519.SH');
    expect(sh?.price).toBe(1);

    client.clear();
    mockGetSnapshotStocks.mockResolvedValue({
      snapshots: [{ symbol: '600519.SH', requested: ['600519.SS'], price: 2 }],
    });
    await batcher.request('600519.SS');
    expect(client.getQueryData(queryKeys.quote.detail('600519.SS'))).toMatchObject({ price: 2 });
    expect(client.getQueryData(queryKeys.quote.detail('600519.SH'))).toMatchObject({ price: 2 });
  });

  it('resolves dropped/unknown symbols to null, never throws', async () => {
    mockGetSnapshotStocks.mockResolvedValue({ snapshots: [{ symbol: 'AAPL', price: 100 }] });

    const [known, unknown] = await Promise.all([
      batcher.request('AAPL'),
      batcher.request('ZZZFAKE'),
    ]);
    expect(known?.price).toBe(100);
    expect(unknown).toBeNull();
    expect(client.getQueryData(queryKeys.quote.detail('ZZZFAKE'))).toBeNull();
  });

  it('routes indexes through the index endpoint and strips the caret spelling', async () => {
    mockGetSnapshotIndexes.mockResolvedValue({ snapshots: [{ symbol: 'GSPC', price: 5000 }] });

    const [a, b] = await Promise.all([
      batcher.request('^GSPC', { isIndex: true }),
      batcher.request('GSPC', { isIndex: true }),
    ]);
    expect(mockGetSnapshotIndexes).toHaveBeenCalledTimes(1);
    expect(mockGetSnapshotIndexes).toHaveBeenCalledWith(['GSPC']);
    expect(mockGetSnapshotStocks).not.toHaveBeenCalled();
    expect(a).toBe(b);
  });

  it('keeps a known row and its age when a refresh drops the symbol or fails', async () => {
    mockGetSnapshotStocks.mockResolvedValueOnce({ snapshots: [{ symbol: 'AAPL', price: 100 }] });
    await batcher.request('AAPL');
    const updatedAt = client.getQueryState(queryKeys.quote.detail('AAPL'))?.dataUpdatedAt;
    mockGetSnapshotStocks.mockResolvedValueOnce({ snapshots: [] });
    await expect(batcher.request('AAPL')).rejects.toThrow('No quote for AAPL');
    mockGetSnapshotStocks.mockRejectedValueOnce(new Error('network'));
    await expect(batcher.request('AAPL')).rejects.toThrow('network');
    expect(client.getQueryData(queryKeys.quote.detail('AAPL'))).toMatchObject({ price: 100 });
    expect(client.getQueryState(queryKeys.quote.detail('AAPL'))?.dataUpdatedAt).toBe(updatedAt);
  });

  it('rejects every pending symbol when the batch call throws, and asks again next time', async () => {
    mockGetSnapshotStocks.mockRejectedValueOnce(new Error('network'));
    await expect(batcher.request('AAPL')).rejects.toThrow('network');
    expect(client.getQueryData(queryKeys.quote.detail('AAPL'))).toBeUndefined();
    mockGetSnapshotStocks.mockResolvedValueOnce({ snapshots: [{ symbol: 'AAPL', price: 101 }] });
    await expect(batcher.request('AAPL')).resolves.toMatchObject({ price: 101 });
  });

  it('binds one batcher per QueryClient', () => {
    expect(getQuoteBatcher(client)).toBe(batcher);
    const other = new QueryClient();
    expect(getQuoteBatcher(other)).not.toBe(batcher);
  });
});

describe('a snapshot that answers after a trade streamed', () => {
  const key = queryKeys.quote.detail('AAPL');
  const answer = async (held: object, wire: object) => {
    const client = new QueryClient();
    client.setQueryData(key, { symbol: 'AAPL', ...held });
    mockGetSnapshotStocks.mockResolvedValue({ snapshots: [{ symbol: 'AAPL', ...wire }] });
    const resolved = await getQuoteBatcher(client).request('AAPL');
    expect(client.getQueryData(key)).toEqual(resolved);
    return resolved;
  };
  const held = { price: 112, change: 12, change_percent: 12, volume: 1, liveTrade: { timestamp: 2_000, price: 112 } };

  it('keeps the newer trade and brings the figures a trade does not carry', async () => {
    expect(await answer(held, { price: 100, change: 0, change_percent: 0, volume: 9, as_of: 1_000 }))
      .toMatchObject({ price: 112, change: 12, change_percent: 12, volume: 9, liveTrade: { price: 112 }, snapshotPrice: 100 });
  });

  it('orders itself by its last trade, not by a later bid or ask', async () => {
    expect(await answer(held, { price: 110, as_of: 3_000, last_trade_at: 1_000 })).toMatchObject({ price: 112, change: 12 });
  });

  it('stands whole once its previous close moves to a new session', async () => {
    expect(await answer({ ...held, previous_close: 100 }, { price: 109, change: -1, previous_close: 110, as_of: 1_000 }))
      .toMatchObject({ price: 109, change: -1 });
  });

  it('replaces a trade no newer than itself', async () => {
    const row = await answer(held, { price: 113, change: 13, change_percent: 13, volume: 9, as_of: 2_000 });
    expect(row).toMatchObject({ price: 113, change: 13 });
    expect(row?.liveTrade).toBeUndefined();
  });

  it('takes the close of a regular-only row from the snapshot under an after-hours trade', async () => {
    expect(await answer({ ...held, regular_only: true, regular_close: 109 }, { price: 110, regular_only: true, as_of: 1_000 }))
      .toMatchObject({ price: 112, regular_close: 110 });
  });
});

describe('writeQuoteFromWs', () => {
  let client: QueryClient;

  beforeEach(() => {
    client = new QueryClient();
  });

  it('merges live fields into an existing entry, preserving REST-authored fields', () => {
    const key = queryKeys.quote.detail('AAPL');
    client.setQueryData(key, {
      symbol: 'AAPL', price: 100, change: 1, change_percent: 1.0,
      previous_close: 99, name: 'Apple Inc',
    });

    writeQuoteFromWs(client, 'AAPL', { price: 101.5, change: 2.5, changePercent: 2.53 });

    expect(client.getQueryData(key)).toMatchObject({
      price: 101.5,
      change: 2.5,
      change_percent: 2.53,
      previous_close: 99,
      name: 'Apple Inc',
    });
  });

  it("pins a regular-only row's close before an extended tick replaces its price, and drops it on a regular one", () => {
    const key = queryKeys.quote.detail('AAPL');
    client.setQueryData(key, { symbol: 'AAPL', price: 105, previous_close: 100, regular_only: true });
    writeQuoteFromWs(client, 'AAPL', { price: 106, change: 1, changePercent: 0.95, extended: true });
    writeQuoteFromWs(client, 'AAPL', { price: 107, change: 2, changePercent: 1.9, extended: true });
    expect(client.getQueryData(key)).toMatchObject({ price: 107, regular_close: 105 });
    writeQuoteFromWs(client, 'AAPL', { price: 108, change: 3, changePercent: 2.9 });
    expect(client.getQueryData(key)).not.toHaveProperty('regular_close');
    // A row that carries extended hours keeps its own regular close.
    client.setQueryData(key, { symbol: 'AAPL', price: 105, regular_close: 104, previous_close: 100 });
    writeQuoteFromWs(client, 'AAPL', { price: 106, change: 2, changePercent: 1.9 });
    expect(client.getQueryData(key)).toMatchObject({ price: 106, regular_close: 104 });
  });

  it('never seeds an entry nobody is watching', () => {
    writeQuoteFromWs(client, 'TSLA', { price: 300, change: 1, changePercent: 0.3 });
    expect(client.getQueryData(queryKeys.quote.detail('TSLA'))).toBeUndefined();
  });
});

describe('snapshotToStockPrice', () => {
  it('maps an available quote at the precision it was quoted', () => {
    expect(
      snapshotToStockPrice('AAPL', {
        symbol: 'AAPL', price: 100.456, change: -1.234, change_percent: -1.216,
        previous_close: 101.69,
      }),
    ).toMatchObject({
      symbol: 'AAPL',
      price: 100.456,
      change: -1.234,
      changePercent: -1.216,
      isPositive: false,
      quoteAvailable: true,
      session: { previousClose: 101.69 },
    });
  });

  it('quotes a row with no close yet at the previous close, keeping its pre-market move', () => {
    // A new day's snapshot before the regular session prints: what every
    // US stock looks like from 4:00 ET until its first tick lands.
    expect(
      snapshotToStockPrice('AAPL', {
        symbol: 'AAPL', price: null, change: 1.36, previous_close: 354.88,
        last_minute_close: 356.23, early_trading_change: 1.36, early_trading_change_percent: 0.38,
      }),
    ).toMatchObject({
      price: 354.88,
      change: 0,
      changePercent: 0,
      quoteAvailable: true,
      session: { previousClose: 354.88, lastMinuteClose: 356.23, earlyTradingChangePercent: 0.38 },
    });
    expect(snapshotToStockPrice('AAPL', { symbol: 'AAPL', price: null }).quoteAvailable).toBe(false);
    expect(snapshotToStockPrice('AAPL', { symbol: 'AAPL', price: null, previous_close: 0 }).quoteAvailable).toBe(false);
  });

  it('carries the trade time, the regular-only flag and the served price into the session', () => {
    expect(
      snapshotToStockPrice('ACME', {
        symbol: 'ACME', price: 105, change: 5, previous_close: 100, last_trade_at: 1_765_000_000_000, regular_only: true,
      }).session,
    ).toMatchObject({ price: 105, previousClose: 100, lastTradeAt: 1_765_000_000_000, regularOnly: true });
  });

  it('keeps a sub-cent tick and a CN fund price unrounded', () => {
    expect(
      snapshotToStockPrice('XXII', { symbol: 'XXII', price: 0.0483, change: -0.0258 }),
    ).toMatchObject({ price: 0.0483, change: -0.0258 });
    expect(
      snapshotToStockPrice('510300.SH', {
        symbol: '510300.SH', price: 3.912, change: 0.0123, asset_class: 'fund', currency: 'CNY',
      }),
    ).toMatchObject({ price: 3.912, change: 0.0123 });
    expect(
      snapshotToStockPrice('600519.SH', {
        symbol: '600519.SH', price: 1500.5, asset_class: 'equity', currency: 'CNY',
      }).price,
    ).toBe(1500.5);
  });

  it('marks a missing quote unavailable with zeroed display fields', () => {
    expect(snapshotToStockPrice('MSFT', null)).toEqual({
      symbol: 'MSFT', price: 0, change: 0, changePercent: 0,
      isPositive: true, quoteAvailable: false, places: 2,
    });
  });
});
