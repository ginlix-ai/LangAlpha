import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { renderHook, act } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';

import { dailyCandle, dailySource } from '@/lib/bars/dailyCandle';
import { queryKeys } from '@/lib/queryKeys';
import type { QuoteRow } from '@/lib/quotes/quoteBatcher';

class FakeWebSocket {
  static CONNECTING = 0; static OPEN = 1; static CLOSING = 2; static CLOSED = 3;
  static last: FakeWebSocket | null = null;
  readyState = 0;
  onopen: (() => void) | null = null;
  onmessage: ((e: MessageEvent) => void) | null = null;
  onclose: ((e: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  constructor(public url: string) {
    FakeWebSocket.last = this;
    setTimeout(() => { this.readyState = 1; this.onopen?.(); }, 0);
  }
  send() {}
  close() { this.readyState = 3; this.onclose?.({ code: 1006, reason: '' }); }
  push(obj: unknown) { this.onmessage?.({ data: JSON.stringify(obj) } as MessageEvent); }
}

vi.mock('@/lib/authToken', async (orig) => ({ ...(await orig<object>()), getAccessToken: async () => null }));

import useMarketDataWS from '../useMarketDataWS';

// 2026-11-03 is Eastern Standard Time, so ET is UTC-5.
const et = (h: number, m: number): number => Date.UTC(2026, 10, 3, h + 5, m);
const tick = (close: number, high: number, low: number, time: number) => ({
  type: 'aggregate',
  data: { symbol: 'AAPL', time, open: close, high, low, close, volume: 100 },
});

const ROW = {
  symbol: 'AAPL', price: 100, previous_close: 100, regular_close: 100, open: 99, high: 105, low: 98,
  change: 0, change_percent: 0, as_of: et(11, 30),
} as unknown as QuoteRow;

const onRender = vi.fn();
let qc: QueryClient;
const cachedRow = () => qc.getQueryData<QuoteRow>(queryKeys.quote.detail('AAPL')) as unknown as Record<string, number>;

async function mountHook() {
  const wrapper = ({ children }: { children: React.ReactNode }) => (
    <QueryClientProvider client={qc}>{children}</QueryClientProvider>
  );
  const hook = renderHook(() => { onRender(); return useMarketDataWS(); }, { wrapper });
  await act(async () => { await vi.advanceTimersByTimeAsync(10); });
  expect(FakeWebSocket.last?.readyState).toBe(1);
  return hook;
}
const push = (frame: unknown) => act(() => { FakeWebSocket.last!.push(frame); });

describe('useMarketDataWS day figures', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(et(12, 0));
    vi.stubGlobal('WebSocket', FakeWebSocket);
    vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, json: async () => ({ enabled: true }) })));
    qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    qc.setQueryData(queryKeys.quote.detail('AAPL'), ROW);
    vi.spyOn(console, 'info').mockImplementation(() => {});
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('measures the change against the quote row previous close and writes it through', async () => {
    const { result } = await mountHook();
    push(tick(110, 110, 110, et(12, 0)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ change: 10, changePercent: 10 });
    push(tick(112, 112, 112, et(12, 1)));
    expect(result.current.prices.get('AAPL')?.changePercent).toBeCloseTo(12);
    expect(cachedRow()).toMatchObject({ change_percent: expect.closeTo(12), last_minute_close: 112, previous_close: 100 });
  });

  it('orders an aggregate by its close while retaining its opening chart bucket', async () => {
    const { result } = await mountHook();
    qc.setQueryData(queryKeys.quote.detail('AAPL'), { ...ROW, as_of: et(11, 59) + 30000 });
    push({ ev: 'AM', sym: 'AAPL', o: 102, h: 106, l: 101, c: 105, v: 20, s: et(11, 59), e: et(12, 0) });
    expect(cachedRow().price).toBe(105);
    expect(result.current.prices.get('AAPL')).toMatchObject({
      timestamp: et(12, 0) - 1, receivedAt: Date.now(),
      barData: { time: Date.UTC(2026, 10, 3, 11, 59) / 1000 },
    });
  });

  it('keeps a daily correction when the next minute still carries the old session range', async () => {
    const { result } = await mountHook();
    push(tick(101, 120, 90, et(12, 0)));
    const head = { time: Date.UTC(2026, 10, 3) / 1000, open: 99, high: 120, low: 90, close: 101, volume: 500 };
    const first = dailySource(undefined, head, 'open', et(11, 59));
    const corrected = dailySource(first, { ...head, high: 105, low: 98 }, 'open', et(12, 1));
    vi.setSystemTime(et(12, 2));
    push(tick(103, 104, 102, et(12, 2)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ high: 120, low: 90 });
    const quote = () => qc.getQueryData<QuoteRow>(queryKeys.quote.detail('AAPL'));
    expect(dailyCandle('AAPL', corrected, quote())).toMatchObject({ high: 105, low: 98, close: 103 });
    push(tick(104, 107, 97, et(12, 3)));
    expect(dailyCandle('AAPL', corrected, quote())).toMatchObject({ high: 107, low: 97, close: 104 });
  });

  it('starts high and low from the row and lets only regular-hours prints move them', async () => {
    const { result } = await mountHook();
    push(tick(104, 104, 103, et(12, 0)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ open: 99, high: 105, low: 98 });
    push(tick(120, 121, 119, et(16, 45)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ price: 120, high: 105, low: 98 });
    push(tick(107, 107, 106, et(15, 59)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ price: 120, high: 107, low: 98 });
  });

  it('takes the day open, high and low from a row that lands after the first print', async () => {
    qc.removeQueries({ queryKey: queryKeys.quote.detail('AAPL') });
    const { result } = await mountHook();
    push(tick(104, 104, 103, et(12, 0)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ open: 104, high: 104, low: 103 });
    act(() => { qc.setQueryData(queryKeys.quote.detail('AAPL'), ROW); });
    push(tick(104, 104, 103, et(12, 1)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ open: 99, high: 105, low: 98 });
  });

  it('counts an evening print toward the coming trade date, so the night is one day that midnight does not split', async () => {
    const { result } = await mountHook();
    push(tick(101, 101, 101, et(19, 59)));
    expect(result.current.prices.get('AAPL')?.volume).toBe(100);
    // 21:05 opens Wednesday's overnight session: a new day, its range untouched.
    push(tick(102, 102, 102, et(21, 5)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ volume: 100, open: null, high: null, low: null, change: 2 });
    // 00:30 Wednesday is the same night.
    push(tick(103, 103, 103, Date.UTC(2026, 10, 4, 5, 30)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ volume: 200, high: null, low: null });
  });

  it("measures an overnight print against a rolled row's previous close", async () => {
    // After 21:00 the row is the coming trade date's: no open yet, and the
    // evening's regular close as its previous close.
    qc.setQueryData(queryKeys.quote.detail('AAPL'), {
      ...ROW, price: null, previous_close: 110, regular_close: null, open: 0, high: 0, low: 0, as_of: et(21, 30),
    } as unknown as QuoteRow);
    const { result } = await mountHook();
    push(tick(121, 121, 121, et(22, 0)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ change: 11, open: null, high: null, low: null });
    expect(result.current.prices.get('AAPL')?.changePercent).toBeCloseTo(10);
  });

  it('reads a row that has not rolled as the day that just ended, though its stamp is tonight\'s', async () => {
    // Quote updates move as_of past 21:00 while the row still describes the
    // regular session: its open, high and low are not the coming day's, and
    // the night's move is measured from its regular close.
    qc.setQueryData(queryKeys.quote.detail('AAPL'), {
      symbol: 'AAPL', price: 110, previous_close: 100, regular_close: 110, regular_trading_change: 10,
      open: 101, high: 111, low: 99, as_of: et(21, 30),
    } as unknown as QuoteRow);
    const { result } = await mountHook();
    push(tick(121, 121, 121, et(22, 0)));
    expect(result.current.prices.get('AAPL')).toMatchObject({ change: 11, open: null, high: null, low: null });
  });

  it('keeps that row the ended day\'s when it is still cached at the next regular open', async () => {
    qc.setQueryData(queryKeys.quote.detail('AAPL'), {
      symbol: 'AAPL', price: 110, previous_close: 100, regular_close: 110, regular_trading_change: 10,
      open: 101, high: 111, low: 99, as_of: et(21, 30),
    } as unknown as QuoteRow);
    const { result } = await mountHook();
    // 09:31 the next morning: the open is this print's, the move from 110.
    push(tick(112, 113, 112, et(21, 30) + 12 * 3600_000 + 60_000));
    expect(result.current.prices.get('AAPL')).toMatchObject({ change: 2, open: 112, high: 113, low: 112 });
  });

  it("measures the night's prints against a regular-only row's close, which the first tick pins", async () => {
    // A source that stops at the regular close: no regular_close field, its price the close.
    qc.setQueryData(queryKeys.quote.detail('AAPL'), {
      symbol: 'AAPL', price: 105, previous_close: 100, change: 5, change_percent: 5, regular_only: true, as_of: et(16, 0),
    } as unknown as QuoteRow);
    const { result } = await mountHook();
    push(tick(106, 106, 106, et(21, 5)));
    expect(result.current.prices.get('AAPL')?.change).toBeCloseTo(1);
    push(tick(107, 107, 107, et(21, 6)));
    expect(result.current.prices.get('AAPL')?.change).toBeCloseTo(2);
    expect(cachedRow()).toMatchObject({ price: 107, regular_close: 105, change: expect.closeTo(2) });
  });

  it('drops a print older than five minutes while keepalives keep the socket up, and clears on close', async () => {
    const { result } = await mountHook();
    push(tick(104, 104, 103, et(12, 0)));
    expect(result.current.prices.size).toBe(1);
    for (let i = 0; i < 18; i++) {
      await act(async () => { await vi.advanceTimersByTimeAsync(20000); });
      push({ type: 'keepalive' });
    }
    expect(FakeWebSocket.last!.readyState).toBe(1);
    expect(result.current.prices.size).toBe(0);

    push(tick(105, 105, 104, et(12, 10)));
    expect(result.current.prices.size).toBe(1);
    act(() => { FakeWebSocket.last!.close(); });
    expect(result.current.prices.size).toBe(0);
  });
});

describe('useMarketDataWS class shares', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(et(12, 0));
    vi.stubGlobal('WebSocket', FakeWebSocket);
    vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, json: async () => ({ enabled: true }) })));
    qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    vi.spyOn(console, 'info').mockImplementation(() => {});
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('files a print the feed spells BRK.B under each spelling that subscribed', async () => {
    qc.setQueryData(queryKeys.quote.detail('BRK-B'), { ...ROW, symbol: 'BRK-B', previous_close: 490 });
    const { result } = await mountHook();
    act(() => { result.current.subscribe(['BRK-B']); });
    push({ ev: 'AM', sym: 'BRK.B', o: 500, h: 501, l: 499, c: 500, v: 10, s: et(12, 0) });
    expect(result.current.prices.get('BRK-B')).toMatchObject({ symbol: 'BRK-B', price: 500 });
    expect(result.current.prices.has('BRK.B')).toBe(false);

    act(() => { result.current.subscribe(['BRK.B']); });
    push({ ev: 'AM', sym: 'BRK.B', o: 502, h: 502, l: 502, c: 502, v: 10, s: et(12, 1) });
    for (const spelling of ['BRK-B', 'BRK.B']) {
      expect(result.current.prices.get(spelling)).toMatchObject({ price: 502, change: 12, volume: 20 });
    }
  });

  it("takes the day's figures from the spelling whose quote row is from the print's day", async () => {
    qc.setQueryData(queryKeys.quote.detail('BRK-B'), { ...ROW, symbol: 'BRK-B', open: 470, as_of: et(11, 30) - 86400000 });
    qc.setQueryData(queryKeys.quote.detail('BRK.B'), { ...ROW, symbol: 'BRK.B', open: 495, high: 510, low: 490 });
    const { result } = await mountHook();
    act(() => { result.current.subscribe(['BRK-B', 'BRK.B']); });
    push({ ev: 'AM', sym: 'BRK.B', o: 500, h: 501, l: 499, c: 500, v: 10, s: et(12, 0) });
    expect(result.current.prices.get('BRK-B')).toMatchObject({ open: 495, high: 510, low: 490 });
  });
});

describe('useMarketDataWS list subscriptions', () => {
  const LIST = ['AAPL', 'MSFT', 'NVDA'];
  const print = (sym: string, c: number, e = et(12, 0)) => ({ ev: 'A', sym, o: c, h: c, l: c, c, v: 1, s: e - 1000, e });
  const priceOf = (sym: string) => qc.getQueryData<QuoteRow>(queryKeys.quote.detail(sym))?.price;
  const wait = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(et(12, 0));
    vi.stubGlobal('WebSocket', FakeWebSocket);
    vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, json: async () => ({ enabled: true }) })));
    qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    for (const symbol of LIST) qc.setQueryData(queryKeys.quote.detail(symbol), { ...ROW, symbol });
    vi.spyOn(console, 'info').mockImplementation(() => {});
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("publishes a list's prints together, in one render, with the quote rows ahead of it", async () => {
    const { result } = await mountHook();
    act(() => { result.current.subscribe(LIST, { coalesce: true }); });
    const before = result.current.prices;
    onRender.mockClear();
    LIST.forEach((sym, i) => push(print(sym, 101 + i)));
    expect(result.current.prices).toBe(before);
    expect(LIST.map(priceOf)).toEqual([101, 102, 103]);

    await wait(250);
    expect(onRender).toHaveBeenCalledTimes(1);
    expect(LIST.map((sym) => result.current.prices.get(sym)?.price)).toEqual([101, 102, 103]);
  });

  it('publishes a burst as soon as it is in, and the next one a quarter second later', async () => {
    const { result } = await mountHook();
    act(() => { result.current.subscribe(LIST, { coalesce: true }); });
    const price = () => result.current.prices.get('AAPL')?.price;
    push(print('AAPL', 101));
    await wait(50);
    expect(price()).toBe(101);
    push(print('AAPL', 102));
    await wait(240);
    expect(price()).toBe(101);
    await wait(20);
    expect(price()).toBe(102);
  });

  it('publishes a symbol at once while anything else subscribes to it, and with the list after', async () => {
    const { result } = await mountHook();
    act(() => {
      result.current.subscribe(LIST, { coalesce: true });
      result.current.subscribe(['AAPL']);
    });
    push(print('AAPL', 101));
    expect(result.current.prices.get('AAPL')?.price).toBe(101);

    act(() => { result.current.unsubscribe(['AAPL']); });
    push(print('AAPL', 102, et(12, 0) + 1000));
    expect(result.current.prices.get('AAPL')?.price).toBe(101);
    await wait(250);
    expect(result.current.prices.get('AAPL')?.price).toBe(102);
  });

  it('publishes what a symbol has waiting as it goes on the chart', async () => {
    const { result } = await mountHook();
    act(() => { result.current.subscribe(LIST, { coalesce: true }); });
    push(print('AAPL', 101));
    expect(result.current.prices.has('AAPL')).toBe(false);
    act(() => { result.current.subscribe(['AAPL']); });
    expect(result.current.prices.get('AAPL')?.price).toBe(101);
  });

  it('publishes nothing from a socket that has closed', async () => {
    const { result } = await mountHook();
    act(() => { result.current.subscribe(LIST, { coalesce: true }); });
    push(print('AAPL', 101));
    act(() => { FakeWebSocket.last!.close(); });
    expect(result.current.prices.size).toBe(0);
    await wait(300);
    expect(result.current.prices.size).toBe(0);
    expect(priceOf('AAPL')).toBe(101);
  });

  it('drops the print of a listed symbol that stopped trading', async () => {
    const { result } = await mountHook();
    act(() => { result.current.subscribe(LIST, { coalesce: true }); });
    push(print('AAPL', 101));
    // Often enough that the socket is not taken for dead.
    for (let i = 0; i < 9; i++) {
      push(print('MSFT', 102 + i));
      await wait(40_000);
    }
    expect([...result.current.prices.keys()]).toEqual(['MSFT']);
  });
});
