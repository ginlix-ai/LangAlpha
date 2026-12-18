import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook, waitFor } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { rowsToChartBars } from '@/lib/bars/barsClient';
import { dailyIndex, windowTime } from '../layoutFrame';
import { fetchStockData } from '@/lib/bars';
import { queryKeys } from '@/lib/queryKeys';
import { chartHistory } from '../queryKeys';
import { paneSeries, paneContext, canUpdateTail, lastSession } from '../paneSeries';
import { linkedTime } from '../paneAxis';
import { resolveLayout } from '../resolveLayout';
import { timeline, usePaneBars, type LayoutFeed } from '../useLayoutBars';
import type { LogicalRange } from 'lightweight-charts';
import { useLayoutNavigation } from '../useLayoutNavigation';
import type { Layout } from '../model.mjs';

vi.mock('@/lib/bars/legacyBars', () => ({ fetchStockData: vi.fn() }));

const layout: Layout = {
  name: 'History', arrangement: 'stack', sessions: 21, panes: [{ symbol: '$symbol', study: 'price' }],
};

function useLayoutBars(spec: Layout, symbol: string, feed?: LayoutFeed, windows?: [string, string][]) {
  return usePaneBars(resolveLayout(spec, symbol, windows && { windows }), feed)[0];
}

function bar(day: number, close: number) {
  return { time: Date.UTC(2026, 0, day) / 1000, open: close, high: close, low: close, close, volume: 100 };
}

it('a refresh revises the last bar and appends a session without losing backfilled history', async () => {
  const client = new QueryClient();
  const fetch = vi.mocked(fetchStockData);
  fetch.mockResolvedValueOnce({
    data: [bar(6, 10), bar(7, 11)],
    meta: { currency: 'USD', displayDecimals: 4, watermark: null, complete: true, marketPhase: null },
  })
    .mockResolvedValueOnce({ data: [bar(5, 9), bar(6, 99)] })
    .mockResolvedValueOnce({ data: [bar(7, 12), bar(8, 13)] })
    .mockResolvedValueOnce({ data: [] });
  const { result, unmount } = renderHook(() => useLayoutBars(layout, 'GOOGL'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history?.dates).toHaveLength(2));
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(result.current.prepended).toBe(1));
    await act(async () => {
      await client.invalidateQueries({ queryKey: chartHistory.bars('GOOGL', '1day', 550) });
    });
    await waitFor(() => expect(result.current.history?.data.GOOGL.map(b => b.close)).toEqual([9, 10, 12, 13]));
    expect(result.current.prepended).toBe(1);
    expect(result.current.history?.display.GOOGL).toEqual({ code: 'USD', decimals: 4 });
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(result.current.hasOlder).toBe(false));
    expect(result.current.history?.dates).toHaveLength(4);
  } finally {
    unmount();
    client.clear();
  }
});

it.each([true, false])('crosses a gap only when every linked symbol has no earlier bars (first window populated: %s)', async populated => {
  const client = new QueryClient();
  const grid: Layout = { ...layout, timeframe: '1min', panes: [...layout.panes, { study: 'price', symbol: 'SPY' }] };
  const fetch = vi.mocked(fetchStockData).mockReset();
  const day = (n: number) => ({ ...bar(n, n), time: Date.UTC(2026, 0, n, 16) / 1000 });
  const dates = { AAPL: populated ? [10, 15, 20] : [10, 20], SPY: [8, 20] };
  fetch.mockResolvedValueOnce({ data: [day(20)] }).mockResolvedValueOnce({ data: [day(20)] })
    .mockImplementation(async (symbol, _, from, to) => ({
      data: dates[symbol as keyof typeof dates].map(day).filter(b => {
        const date = new Date(b.time * 1000).toISOString().slice(0, 10);
        return date >= from! && date <= to!;
      }),
    }));
  const { result, unmount } = renderHook(() => useLayoutBars(grid, 'AAPL'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history?.dates).toEqual([day(20).time]));
    await act(async () => { await result.current.loadOlder(); });
    if (populated) {
      await waitFor(() => expect(result.current.history?.dates).toEqual([15, 20].map(n => day(n).time)));
      expect(fetch).toHaveBeenCalledTimes(4);
      await act(async () => { await result.current.loadOlder(); });
      await act(async () => { await result.current.loadOlder(); });
    }
    await waitFor(() => expect(result.current.history?.data.AAPL).toEqual(dates.AAPL.map(day)));
    expect(result.current.history?.data.SPY).toEqual(dates.SPY.map(day));
    expect(fetch).toHaveBeenCalledTimes(populated ? 8 : 6);
  } finally {
    unmount();
    client.clear();
  }
});

it('preserves native sessions and warmups and joins only the two legs of a comparison', () => {
  const prices = [10, 20, 30, 40, 50].map((c, i) => bar(i + 1, c));
  const peer = prices.filter(b => b.close !== 40);
  const history = timeline({ NVDA: prices, SMH: peer, IPO: [prices[4]] });
  expect(history.dates).toEqual(prices.map(b => b.time));
  const pane = { study: 'price' as const, symbol: '$symbol', ma: [3] };
  const price = paneSeries(pane, 'NVDA', history.data.NVDA, undefined, prices[4].time, prices[0].time);
  expect(price.averages[0].at(-1)?.value).toBe(40);
  const pair = paneSeries({ study: 'strength', symbol: '$symbol', period: 3, benchmark: 'SMH' },
    'NVDA', prices, peer, prices[4].time, prices[0].time);
  expect(pair.bars).toEqual(peer);
  expect(lastSession(peer, undefined, prices[0].time, prices[3].time)).toBe(prices[2].time);
  expect(lastSession(prices, peer, prices[0].time, prices[3].time)).toBe(prices[2].time);
  expect(lastSession(prices, peer, prices[3].time, prices[3].time)).toBeUndefined();
  expect(pair.rows.map(p => p.value)).toEqual([null, null, null, 0]);
  expect(paneContext(pane, 'NVDA', price, prices[0].time, prices[4].time, prices[3].time))
    .toMatchObject({ through: '2026-01-05', asOf: '2026-01-04', value: 40, price: { averages: [30] } });
  expect(canUpdateTail(price, [...prices.slice(0, -1), bar(5, 55)], price.rows)).toBe(true);
  expect(canUpdateTail(price, [bar(1, 23), ...prices.slice(1)], price.rows)).toBe(false);
  expect(canUpdateTail(price, prices, [{ value: 77 }, ...price.rows.slice(1)])).toBe(false);
});

it('preserves unrelated series references during a benchmark print', async () => {
  const client = new QueryClient();
  const now = Date.UTC(2026, 0, 7, 16);
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(now);
  for (const symbol of ['GOOGL', 'SPY']) {
    client.setQueryData(queryKeys.quote.detail(symbol), { symbol, price: 10, as_of: now - 1 });
    vi.mocked(fetchStockData).mockResolvedValueOnce({
      data: [bar(6, 9), bar(7, 10)], meta: { complete: false, marketPhase: 'open', watermark: null },
    });
  }
  const grid: Layout = { ...layout, panes: [...layout.panes, { study: 'price', symbol: 'SPY' }] };
  const feed = { subscribe: vi.fn(), unsubscribe: vi.fn(), prices: new Map() };
  const { result, unmount } = renderHook(() => useLayoutBars(grid, 'GOOGL', feed), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history?.dates).toHaveLength(2));
    act(() => { client.setQueryData(queryKeys.quote.detail('GOOGL'), {
      symbol: 'GOOGL', as_of: now - 1, price: 11, liveTrade: { timestamp: now + 1, receivedAt: now, price: 11, high: 14, low: 8 },
    }); });
    await waitFor(() => expect(result.current.history?.data.GOOGL.at(-1)?.close).toBe(11));
    act(() => { client.setQueryData(queryKeys.quote.detail('GOOGL'), {
      symbol: 'GOOGL', as_of: now - 1, price: 12,
      liveTrade: { timestamp: now + 2, receivedAt: now + 2, price: 12, high: 13, low: 9 },
    }); });
    await waitFor(() => expect(result.current.history?.data.GOOGL.at(-1))
      .toMatchObject({ close: 12, high: 14, low: 8 }));
    const prev = result.current.history!;
    act(() => { client.setQueryData(queryKeys.quote.detail('SPY'), {
      symbol: 'SPY', as_of: now - 1, price: 19, liveTrade: { timestamp: now + 1, price: 19 },
    }); });
    await waitFor(() => expect(result.current.history?.data.SPY.at(-1)?.close).toBe(19));
    expect(result.current.history?.data.GOOGL).toBe(prev.data.GOOGL);
    expect(result.current.history?.dates).toBe(prev.dates);
  } finally {
    unmount();
    client.clear();
    vi.useRealTimers();
  }
});

it('keeps a trade newer than an in-flight poll, then accepts a later correction and the official close', async () => {
  const client = new QueryClient();
  const now = Date.UTC(2026, 0, 7, 16);
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(now);
  const day = (close: number, marketPhase = 'open') => ({
    data: [bar(6, 10), bar(7, close)], meta: { complete: false, marketPhase, watermark: null },
  });
  let release!: (response: ReturnType<typeof day>) => void;
  const delayed = new Promise<ReturnType<typeof day>>(resolve => { release = resolve; });
  const fetch = vi.mocked(fetchStockData);
  fetch.mockResolvedValueOnce(day(11)).mockReturnValueOnce(delayed)
    .mockResolvedValueOnce(day(12)).mockResolvedValueOnce({ data: [] })
    .mockResolvedValueOnce(day(14)).mockResolvedValueOnce(day(15, 'post'));
  const symbol = 'GOOGL';
  client.setQueryData(queryKeys.quote.detail(symbol), { symbol, price: 8, as_of: now - 1000 });
  const feed = (time: number, close: number) => ({
    subscribe: vi.fn(), unsubscribe: vi.fn(),
    prices: new Map([[symbol, {
      symbol, price: close, open: 11, high: 20, low: 6, close, volume: 4, timestamp: time - 120000, receivedAt: time,
      change: null, changePercent: null,
      barData: { ...bar(7, close), low: 9, volume: 1 },
    }]]),
  });
  const { result, rerender, unmount } = renderHook(
    props => useLayoutBars(layout, symbol, props), {
      initialProps: feed(now - 1, 8),
      wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    },
  );
  const head = () => result.current.history?.data[symbol].at(-1);
  const refresh = () => client.invalidateQueries({ queryKey: chartHistory.bars(symbol, '1day', 550) });
  try {
    await waitFor(() => expect(head()?.close).toBe(11));
    const request = refresh();
    vi.setSystemTime(now + 2000);
    rerender(feed(now + 1000, 13));
    expect(head()).toMatchObject({ open: 11, high: 13, low: 9, close: 13, volume: 100 });
    await act(async () => { release(day(12)); await request; });
    await waitFor(() => expect(head()?.open).toBe(12));
    expect(head()?.close).toBe(13);
    // Neither an unchanged poll nor an empty response proves the trade stale.
    await act(refresh);
    expect(head()?.close).toBe(13);
    await act(refresh);
    expect(head()?.close).toBe(13);
    await act(refresh);
    await waitFor(() => expect(head()?.close).toBe(14));
    rerender(feed(Date.UTC(2026, 0, 7, 22), 42));
    expect(head()?.close).toBe(14);
    await act(refresh);
    await waitFor(() => expect(head()?.close).toBe(15));
    rerender(feed(now + 3000, 21));
    expect(head()?.close).toBe(15);
    expect(result.current.history?.dates).toHaveLength(2);
  } finally {
    unmount();
    client.clear();
    vi.useRealTimers();
  }
});

it.each([{ revision: 2 }, { priceTreatment: 'raw' }])('replaces the entire series and backfill after a rebuild %j', async change => {
  const client = new QueryClient();
  const meta = { complete: false, marketPhase: 'post', watermark: null, revision: 1, priceTreatment: 'adjusted' };
  const rebuilt = { ...meta, ...change };
  const fetch = vi.mocked(fetchStockData);
  fetch.mockReset().mockResolvedValueOnce({ data: [bar(6, 10), bar(7, 12)], meta })
    .mockResolvedValueOnce({ data: [bar(5, 8)], meta: { ...meta, revision: 0 } })
    .mockResolvedValueOnce({ data: 'revision' in change ? [] : [bar(7, 6)], meta: rebuilt })
    .mockResolvedValueOnce({ data: [bar(6, 5), bar(7, 6)], meta: rebuilt })
    .mockResolvedValueOnce({ data: [bar(5, 4)], meta: { ...rebuilt, revision: 0 } })
    .mockResolvedValueOnce({ data: [bar(4, 3)], meta: { ...rebuilt, priceTreatment: 'incompatible' } });
  const { result, unmount } = renderHook(() => useLayoutBars(layout, 'GOOGL'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  const closes = () => result.current.history?.data.GOOGL.map(b => b.close);
  try {
    await waitFor(() => expect(closes()).toEqual([10, 12]));
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(closes()).toEqual([8, 10, 12]));
    await act(async () => { await client.invalidateQueries({ queryKey: chartHistory.bars('GOOGL', '1day', 550) }); });
    await waitFor(() => expect(closes()).toEqual([5, 6]));
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(closes()).toEqual([4, 5, 6]));
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(result.current.olderFailed).toBe(true));
    expect(closes()).toEqual([4, 5, 6]);
    const adjusted = { ...rebuilt, priceTreatment: 'incompatible' };
    fetch.mockResolvedValueOnce({ data: [bar(6, 50), bar(7, 60)], meta: adjusted })
      .mockResolvedValueOnce({ data: [bar(5, 40)], meta: adjusted });
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(closes()).toEqual([50, 60]));
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(closes()).toEqual([40, 50, 60]));
  } finally {
    unmount();
    client.clear();
  }
});

it('keeps a one-minute MA layout within the initial week without a replay', async () => {
  const client = new QueryClient();
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(Date.UTC(2026, 0, 14, 17));
  const fetch = vi.mocked(fetchStockData).mockReset().mockResolvedValue({ data: [bar(14, 10)] });
  const grid: Layout = { ...layout, timeframe: '1min', panes: [{ symbol: '$symbol', study: 'price', ma: [200] }] };
  const { result, unmount } = renderHook(() => useLayoutBars(grid, 'COMP'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history).toBeTruthy());
    expect(fetch.mock.calls[0].slice(0, 4)).toEqual(['COMP', '1min', '2026-01-07', '2026-01-14']);
  } finally {
    vi.useRealTimers();
    unmount();
    client.clear();
  }
});

it('includes the earliest unlinked pane and its warmup when replaying a backfilled chart', async () => {
  const client = new QueryClient();
  const fetch = vi.mocked(fetchStockData).mockReset().mockResolvedValue({ data: [bar(7, 12)] });
  const replay: Layout = { ...layout, panes: [...layout.panes, { symbol: '$symbol', study: 'price', ma: [200] }] };
  const { result, unmount } = renderHook(() => useLayoutBars(replay, 'GOOGL', undefined, [
    ['2025-08-01', '2025-10-01'], ['2017-01-01', '2017-04-01'],
  ]), { wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> });
  try {
    await waitFor(() => expect(result.current.history?.dates).toHaveLength(1));
    expect(Date.parse(fetch.mock.calls[0][2]!)).toBeLessThanOrEqual(Date.parse('2017-01-01') - 320 * 86400000);
  } finally {
    unmount();
    client.clear();
  }
});

it('keeps the visible session through a rolling history and ignores calendar changes after a click', () => {
  const preset = { from: 0, to: 3 };
  const { result, rerender } = renderHook(
    dates => useLayoutNavigation([{ timeframe: '1day', dates, preset }], 'rolling'),
    { initialProps: [10, 20, 30, 40] },
  );
  act(() => result.current.navigate(0, { from: 0.5, to: 2.5 } as LogicalRange));
  rerender([20, 30, 40, 50]);
  expect(result.current.views[0]).toEqual({ from: -0.5, to: 1.5, manual: true });
  rerender([5, 10, 20, 30, 40, 50]);
  expect(result.current.views[0]).toEqual({ from: 1.5, to: 3.5, manual: true });
  act(() => result.current.reset());
  result.current.driverRef.current = 0;
  rerender([5, 10, 20, 30, 40, 50, 60]);
  expect(result.current.driverRef.current).toBeNull();
  expect(result.current.views[0]).toEqual({ ...preset, manual: false });
});

it('anchors both ends across inserted sessions and uses the preset while either end is missing', () => {
  const preset = { from: 1, to: 2 };
  const { result, rerender } = renderHook(
    dates => useLayoutNavigation([{ timeframe: '1day', dates, preset }], 'rebuild'),
    { initialProps: [10, 20, 30, 40] },
  );
  act(() => result.current.navigate(0, { from: 1, to: 3 } as LogicalRange));
  rerender([20, 30, 35, 40]);
  expect(result.current.views[0]).toEqual({ from: 0, to: 3, manual: true });
  rerender([20, 30, 35, 50]);
  expect(result.current.views[0]).toEqual({ ...preset, manual: false });
  rerender([10, 30, 40, 50]);
  expect(result.current.views[0]).toEqual({ ...preset, manual: false });
  rerender([10, 20, 40, 50]);
  expect(result.current.views[0]).toEqual({ from: 1, to: 2, manual: true });
});

it('preserves partial bars and right whitespace when history fills a gap and appends a new session', () => {
  const { result, rerender } = renderHook(
    dates => useLayoutNavigation([{ timeframe: '1day', dates, preset: { from: 0, to: 3 } }], 'gutter'),
    { initialProps: [10, 20, 40] },
  );
  act(() => result.current.navigate(0, { from: 0.75, to: 4.5 } as LogicalRange));
  rerender([5, 10, 20, 30, 40, 50]);
  expect(result.current.views[0]).toEqual({ from: 1.75, to: 6.5, manual: true });
});

it('keeps a healthy pin without sending empty selected history to panels', async () => {
  const client = new QueryClient();
  vi.mocked(fetchStockData).mockResolvedValueOnce({ data: [] }).mockResolvedValueOnce({ data: [bar(6, 10)] });
  const grid: Layout = { ...layout, panes: [...layout.panes, { study: 'price', symbol: 'SPY' }], panels: ['monthly-returns'] };
  const { result, unmount } = renderHook(() => useLayoutBars(grid, 'GOOGL'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await waitFor(() => expect(result.current.history?.data.SPY).toHaveLength(1));
  expect(result.current.error).toBe('GOOGL');
  expect(result.current.panelBars).toBeUndefined();
  unmount();
  client.clear();
});

it('includes earlier sessions on the cursor date without duplicating the cursor', async () => {
  const client = new QueryClient();
  const grid: Layout = { ...layout, panes: [...layout.panes, { symbol: 'BTC-USD', study: 'price' }] };
  const evening = { ...bar(6, 42), time: Date.UTC(2026, 0, 6, 19) / 1000, tradeDay: bar(7, 42).time };
  const fetch = vi.mocked(fetchStockData).mockReset()
    .mockResolvedValueOnce({ data: [bar(7, 11)] })
    .mockResolvedValueOnce({ data: [evening] })
    .mockImplementation(async (symbol, _, from, to) => {
      const day = symbol === 'AAPL' ? '2026-01-06' : '2026-01-07';
      if (!from || !to || from > day || to < day) return { data: [] };
      return { data: symbol === 'AAPL' ? [bar(6, 10)] : [evening] };
    });
  const { result, unmount } = renderHook(() => useLayoutBars(grid, 'AAPL'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history?.dates).toHaveLength(2));
    await act(async () => { await result.current.loadOlder(); });
    await waitFor(() => expect(result.current.history?.dates).toEqual([bar(6, 10).time, evening.time, bar(7, 11).time]));
    expect(result.current.history?.data.AAPL).toEqual([bar(6, 10), bar(7, 11)]);
    expect(fetch.mock.calls.filter(([symbol]) => symbol === 'BTC-USD').at(-1)?.[3]).toBe('2026-01-07');
    expect(result.current.history?.data['BTC-USD']).toEqual([evening]);
  } finally {
    unmount();
    client.clear();
  }
});

it('pairs by trading date across the weekend and reports the same relative return to chat', () => {
  const prices = [bar(9, 100), bar(12, 120)];
  const crypto = [100, 105, 110, 110].map((c, i) => {
    const b = bar(i + 9, c);
    return { ...b, time: b.time - 5 * 3600, tradeDay: b.time };
  });
  const pane = { study: 'strength' as const, symbol: '$symbol', period: 1, benchmark: 'BTC-USD' };
  const from = prices[0].time, through = prices[1].time;
  const pair = paneSeries(pane, 'AAPL', prices, crypto, through, from);
  const time = lastSession(prices, crypto, from, through);
  expect(time).toBe(through);
  expect(pair.bars).toEqual(prices);
  expect(pair.rows[1].value).toBeCloseTo(10);
  expect(paneContext(pane, 'AAPL', pair, from, through, time!)).toMatchObject({
    asOf: '2026-01-12', value: pair.rows[1].value,
  });
  expect(lastSession(crypto, prices, from, through)).toBe(crypto[3].time);
  // A replay ending on the crypto stamp cannot borrow a later equity close.
  const cutoff = crypto[3].time;
  expect(lastSession(crypto, prices, from, cutoff)).toBeUndefined();
  const reverse = paneSeries({ ...pane, benchmark: 'AAPL' }, 'BTC-USD', crypto, prices, cutoff, crypto[0].time);
  expect(reverse.bars).toEqual([crypto[0]]);
});

it('matches only simultaneous intraday observations and reports minute precision to chat', () => {
  const rows = [100, 101, 110].map((close, i) => ({ ...bar(6, close), time: bar(6, close).time + i * 900 }));
  const peer = [rows[0], { ...rows[2], close: 105 }];
  const pane = { study: 'strength' as const, symbol: '$symbol', period: 1, benchmark: 'SPY' };
  const start = rows[0].time, end = rows[2].time;
  const series = paneSeries(pane, 'AAPL', rows, peer, end, start, true);
  expect(series.bars).toEqual([rows[0], rows[2]]);
  expect(lastSession(rows, peer, start, end, rows[1].time, true)).toBe(start);
  expect(paneContext(pane, 'AAPL', series, start, end, end)).toMatchObject({
    from: '2026-01-06T00:00', asOf: '2026-01-06T00:30', value: expect.closeTo(5),
  });
});

it('keeps both repeated hours and replays the same instant after adding a second venue', async () => {
  const client = new QueryClient();
  const grid: Layout = { ...layout, timeframe: '15min' };
  const times = ['2026-11-01T05:15Z', '2026-11-01T06:15Z', '2026-12-01T09:30Z', '2026-12-01T14:30Z'];
  vi.mocked(fetchStockData).mockReset().mockImplementation(async (symbol, _interval, _from, _to, options) => ({
    data: rowsToChartBars(times.slice(symbol === 'BTC-USD' ? 0 : 2).map(time => ({
      ...bar(1, 100), time: Date.parse(time),
    })), options?.chartTz ?? 'America/New_York'),
  }));
  const { result, rerender, unmount } = renderHook(({ spec, symbol }) => useLayoutBars(spec, symbol), {
    initialProps: { spec: grid, symbol: 'BTC-USD' },
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history?.dates).toEqual(times.map(t => Date.parse(t) / 1000)));
    rerender({ spec: grid, symbol: 'AAPL' });
    await waitFor(() => expect(result.current.history?.dates).toHaveLength(2));
    expect(result.current.timezone).toBe('America/New_York');
    const captured = windowTime(result.current.history!.dates[1]);
    rerender({ spec: { ...grid, panes: [...grid.panes, { symbol: 'VOD.L', study: 'price' }] }, symbol: 'AAPL' });
    await waitFor(() => expect(result.current.history?.data['VOD.L']).toHaveLength(2));
    expect(result.current.timezone).toBe('UTC');
    expect(captured).toBe('2026-12-01T14:30:00');
    expect(dailyIndex(result.current.history!.dates, captured)).toBe(1);
  } finally {
    unmount();
    client.clear();
  }
});

it('folds new minutes once and reconciles intraday bars without changing the cached seed', async () => {
  const client = new QueryClient();
  vi.useFakeTimers({ toFake: ['Date'] });
  const seed = bar(6, 100);
  const rolled = { ...bar(6, 103), time: seed.time + 900 };
  const received = Date.now();
  const fetch = vi.mocked(fetchStockData).mockReset().mockResolvedValueOnce({ data: [seed] })
    .mockResolvedValueOnce({ data: [{ ...seed }] })
    .mockResolvedValueOnce({ data: [{ ...seed, close: 102, high: 102, volume: 110 }] })
    .mockResolvedValueOnce({ data: [] })
    .mockResolvedValueOnce({ data: [{ ...seed, close: 102, high: 102, volume: 120 }] })
    .mockResolvedValueOnce({ data: [rolled] });
  const refresh = async () => {
    vi.setSystemTime(Date.now() + 5000);
    await act(() => client.invalidateQueries({ queryKey: chartHistory.bars('AAPL', '15min', 60, 'UTC') }));
    await waitFor(() => expect(result.current.checked).toBe(Date.now()));
  };
  const grid: Layout = { ...layout, timeframe: '15min' };
  const { result, rerender, unmount } = renderHook((minute: number) => {
    const time = seed.time + minute * 60;
    const tick = { symbol: 'AAPL', price: 101, timestamp: time * 1000, receivedAt: received + minute * 1000,
      ...bar(6, 101), change: null, changePercent: null, barData: { ...bar(6, 101), time, volume: 5 } };
    return useLayoutBars(grid, 'AAPL', { prices: new Map([['AAPL', tick]]), subscribe: vi.fn(), unsubscribe: vi.fn() });
  }, { initialProps: 1, wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> });
  try {
    await waitFor(() => expect(result.current.history?.data.AAPL[0].volume).toBe(105));
    rerender(1);
    expect(result.current.history?.data.AAPL[0].volume).toBe(105);
    await refresh();
    expect(result.current.history?.data.AAPL[0]).toMatchObject({ close: 101, volume: 105 });
    await refresh();
    expect(result.current.history?.data.AAPL[0]).toMatchObject({ close: 102, volume: 110 });
    rerender(15);
    expect(result.current.history?.dates).toEqual([seed.time, seed.time + 900]);
    expect(seed.volume).toBe(100);
    await refresh();
    expect(result.current.history?.data.AAPL[1]).toMatchObject({ close: 101, volume: 5 });
    rerender(16);
    await refresh();
    await waitFor(() => expect(result.current.history?.data.AAPL[0].volume).toBe(120));
    expect(result.current.history?.data.AAPL[1]).toMatchObject({ close: 101, volume: 10 });
    await refresh();
    expect(result.current.history?.data.AAPL.slice(1)).toEqual([rolled]);
    expect(fetch.mock.calls.map(call => call[1])).toEqual(Array(6).fill('15min'));
  } finally {
    vi.useRealTimers();
    unmount();
    client.clear();
  }
});

it.each(['BTCUSD', 'EURUSD'])('loads and refreshes %s by UTC date before New York midnight', async symbol => {
  const client = new QueryClient();
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(Date.UTC(2026, 0, 6, 0, 30));
  const fetch = vi.mocked(fetchStockData).mockReset().mockResolvedValue({ data: [bar(6, 100)] });
  const grid: Layout = { ...layout, timeframe: '15min' };
  const { result, unmount } = renderHook(() => useLayoutBars(grid, symbol), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history).toBeTruthy());
    await act(() => client.invalidateQueries());
    expect(fetch.mock.calls.map(call => call[3])).toEqual(['2026-01-06', '2026-01-06']);
    expect(result.current.timezone).toBe('UTC');
  } finally {
    unmount();
    client.clear();
    vi.useRealTimers();
  }
});

it('requests the current crypto date before the New York date rolls over', async () => {
  const client = new QueryClient();
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(Date.UTC(2026, 11, 9, 1));
  const fetch = vi.mocked(fetchStockData).mockReset().mockResolvedValue({ data: [bar(7, 11)] });
  const grid: Layout = { ...layout, panes: [...layout.panes, { symbol: 'BTC-USD', study: 'price' }] };
  const { result, unmount } = renderHook(() => useLayoutBars(grid, 'AAPL'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.history).toBeTruthy());
    expect(fetch.mock.calls.map(([symbol, , , to]) => [symbol, to])).toEqual([
      ['AAPL', '2026-12-08'], ['BTC-USD', '2026-12-09'],
    ]);
  } finally {
    unmount();
    client.clear();
    vi.useRealTimers();
  }
});

it('links the containing candle across intervals and leaves missing sessions alone', () => {
  const start = Date.UTC(2026, 0, 7, 14, 30) / 1000;
  const fine = { symbol: 'NVDA', timeframe: '5min', bars: [{ time: start + 300 }] } as const;
  const coarse = { symbol: 'NVDA', timeframe: '15min', bars: [{ time: start }, { time: start + 1800 }] } as const;
  expect(linkedTime(start + 300, fine, coarse)).toBe(start);
  expect(linkedTime(start + 900, fine, coarse)).toBeUndefined();
  const day = Date.UTC(2026, 0, 7) / 1000;
  const daily = { symbol: 'BTC-USD', timeframe: '1day', bars: [{ time: day - 18000, tradeDay: day }] } as const;
  expect(linkedTime(start, coarse, daily)).toBe(day - 18000);
  expect(linkedTime(day - 18000, daily, coarse)).toBe(start + 1800);
  expect(linkedTime(start + 86400, coarse, daily)).toBeUndefined();
});

it('linked zoom follows peers at one interval and survives a change on another axis', () => {
  const dates = [10, 20, 30, 40];
  const preset = { from: 0, to: 3 };
  const { result, rerender } = renderHook((tf: '1day' | '1hour' | '5min') =>
    useLayoutNavigation([{ timeframe: tf, dates, preset }, { timeframe: '5min', dates, preset },
      { timeframe: '5min', dates, preset }], 'multi'), { initialProps: '1day' as '1day' | '1hour' | '5min' });
  act(() => result.current.navigate(1, { from: 1, to: 2 } as LogicalRange));
  rerender('1hour');
  expect(result.current.views.map(v => v.manual)).toEqual([false, true, true]);
  expect(result.current.views[1]).toEqual(result.current.views[2]);
  rerender('5min');
  expect(result.current.views[0]).toEqual(result.current.views[1]);
  rerender('1day');
  act(() => result.current.toggle());
  act(() => result.current.navigate(2, { from: 2, to: 3 } as LogicalRange));
  expect(result.current.views.map(v => v.from)).toEqual([0, 1, 2]);
});

it('shares a subscription across intervals and keeps freshness scoped to each bar source', async () => {
  const grid: Layout = { ...layout, timeframe: '15min', panes: [
    { symbol: 'SPY', study: 'price' }, { symbol: '$symbol', study: 'index', benchmark: 'SPY' },
    { symbol: 'SPY', study: 'price', timeframe: '5min' },
  ] };
  const client = new QueryClient();
  const fetch = vi.mocked(fetchStockData).mockClear();
  const feed = { prices: new Map(), subscribe: vi.fn(), unsubscribe: vi.fn() };
  fetch.mockImplementation(async (symbol, interval) => ({
    data: [bar(6, 101)],
    meta: { currency: 'USD', watermark: null, complete: true, marketPhase: null,
      freshness: { label: interval === '5min' ? 'stale' : 'live', source: symbol === 'SPY' ? 'fmp' : 'yfinance', measured: true } },
  }));
  const { result, unmount } = renderHook(() => usePaneBars(resolveLayout(grid, 'NVDA', {
    timeframes: ['15min', '15min', '1day'], windows: [['2026-01-05', '2026-01-06'], ['2026-01-05', '2026-01-06'], ['2001-01-01', '2001-01-02']],
  }), feed), { wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> });
  try {
    await waitFor(() => expect(result.current.every(g => g.history)).toBe(true));
    expect(feed.subscribe.mock.calls).toEqual([[['SPY']]]);
    expect(fetch).toHaveBeenCalledTimes(3);
    const [, , from, to] = fetch.mock.calls.find(([, tf]) => tf === '5min')!;
    expect(Date.parse(to!) - Date.parse(from!)).toBeLessThan(40 * 86400000);
    const [shared, fast] = result.current;
    expect(shared.status.SPY.freshness?.label).toBe('live');
    expect(shared.status.NVDA.freshness?.source).toBe('yfinance');
    expect(fast.status.SPY.freshness?.label).toBe('stale');
    fetch.mockImplementation(async (_, interval) => interval === '5min' ? { data: [], error: 'offline' } : { data: [] });
    await act(async () => { await client.invalidateQueries(); });
    await waitFor(() => expect(result.current[1].status.SPY.failed).toBe(true));
    expect(result.current[0].status.SPY.freshness?.label).toBe('live');
    expect(result.current[0].stale).toBe(false);
  } finally {
    unmount();
    expect(feed.unsubscribe.mock.calls).toEqual([[['SPY']]]);
    fetch.mockReset();
    client.clear();
  }
});

it('retains all five-minute ticks when a preceding pane joins its interval', async () => {
  const client = new QueryClient();
  const seed = bar(7, 100);
  const fetch = vi.mocked(fetchStockData).mockReset().mockResolvedValue({ data: [seed] });
  const received = Date.now() + 1000;
  const { result, rerender, unmount } = renderHook(({ joined, minute }) => {
    const grid: Layout = { ...layout, timeframe: joined ? '5min' : '15min',
      panes: [...layout.panes, { study: 'price', symbol: '$symbol', timeframe: '5min' }] };
    const time = seed.time + minute * 60;
    const candle = { ...bar(7, minute === 5 ? 105 : 107), time, volume: 5 };
    const tick = { ...candle, symbol: 'SPY', price: candle.close, timestamp: time * 1000,
      receivedAt: received + minute, change: null, changePercent: null, barData: candle };
    return usePaneBars(resolveLayout(grid, 'SPY'), { prices: new Map([['SPY', tick]]), subscribe: vi.fn(), unsubscribe: vi.fn() });
  }, { initialProps: { joined: false, minute: 5 },
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> });
  try {
    await waitFor(() => expect(result.current[1].history?.dates).toHaveLength(2));
    rerender({ joined: false, minute: 10 });
    const before = result.current[1].history!.data.SPY;
    expect(before.map(b => b.close)).toEqual([100, 105, 107]);
    rerender({ joined: true, minute: 10 });
    expect(result.current).toHaveLength(1);
    expect(result.current[0].history?.data.SPY).toEqual(before);
    expect(fetch).toHaveBeenCalledTimes(2);
  } finally {
    unmount();
    fetch.mockReset();
    client.clear();
  }
});

it('keeps the manual window from another interval when re-enabling sync', () => {
  const axis = { dates: [10, 20, 30, 40], preset: { from: 0, to: 3 } };
  const { result } = renderHook(() => useLayoutNavigation([
    { ...axis, timeframe: '1day' }, { ...axis, timeframe: '5min' }, { ...axis, timeframe: '5min' },
  ], 'relink'));
  act(() => result.current.toggle());
  act(() => result.current.navigate(2, { from: 1, to: 2 } as LogicalRange));
  act(() => result.current.setActive(0));
  act(() => result.current.toggle());
  expect(result.current.views.map(v => v.from)).toEqual([0, 1, 1]);
});

it('flags a legacy layout window on a changed interval without applying it', () => {
  const grid: Layout = { ...layout, panes: [...layout.panes, { ...layout.panes[0], timeframe: '5min' }] };
  const windows: [string, string][] = [['2026-01-01', '2026-01-05']];
  const plan = resolveLayout(grid, 'NVDA', { id: 'original', linked: true, windows });
  expect(plan.panes[1].replay).toBe('unmatched');
  expect(resolveLayout(grid, 'NVDA', { linked: true, windows }).panes[1].replay).toBeUndefined();
});
