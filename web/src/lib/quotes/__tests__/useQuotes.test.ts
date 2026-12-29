import { QueryClient } from '@tanstack/react-query';
import { act, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { queryKeys } from '@/lib/queryKeys';
import { renderHookWithProviders } from '@/test/utils';
import { writeQuoteFromWs } from '../quoteWriteThrough';
import { useQuotes } from '../useQuotes';

const fetchSnapshotBatch = vi.hoisted(() => vi.fn());
vi.mock('../snapshotApi', () => ({ fetchSnapshotBatch }));

afterEach(() => { vi.useRealTimers(); });

/** React Query tells its readers of a write a timer later. */
const told = () => new Promise((resolve) => { setTimeout(resolve, 10); });

it('shows the latest price when two updates share a timestamp', async () => {
  const queryClient = new QueryClient();
  const key = queryKeys.quote.detail('AAPL');
  const updatedAt = Date.now();
  const symbols = ['AAPL'];
  queryClient.setQueryData(key, { symbol: 'AAPL', price: 10 }, { updatedAt });
  const { result } = renderHookWithProviders(
    () => useQuotes(symbols, { refetchInterval: false }),
    { queryClient },
  );
  expect(result.current.quotes.AAPL?.price).toBe(10);

  act(() => {
    queryClient.setQueryData(key, { symbol: 'AAPL', price: 11 }, { updatedAt });
  });
  await waitFor(() => expect(result.current.quotes.AAPL?.price).toBe(11));
});

it('gives back the same quotes until a row changes, to a caller that builds its list each render', () => {
  const queryClient = new QueryClient();
  for (const symbol of ['AAPL', 'MSFT']) queryClient.setQueryData(queryKeys.quote.detail(symbol), { symbol, price: 10 });
  const { result, rerender } = renderHookWithProviders(
    () => useQuotes(['aapl', 'MSFT'], { refetchInterval: false }),
    { queryClient },
  );
  const { quotes, pending } = result.current;
  rerender();
  expect(result.current.quotes).toBe(quotes);
  expect(result.current.pending).toBe(pending);

  act(() => { queryClient.setQueryData(queryKeys.quote.detail('AAPL'), { symbol: 'AAPL', price: 11 }); });
  return waitFor(() => {
    expect(result.current.quotes.AAPL?.price).toBe(11);
    expect(result.current.quotes.MSFT).toBe(quotes.MSFT);
    expect(result.current.pending).toBe(pending);
  });
});

it('leaves trades to a reader that renders for them itself, which finds the newest row, and still renders for a poll', async () => {
  const queryClient = new QueryClient();
  const key = queryKeys.quote.detail('AAPL');
  queryClient.setQueryData(key, { symbol: 'AAPL', price: 10 });
  const onRender = vi.fn();
  const { result, rerender } = renderHookWithProviders(() => {
    onRender();
    return useQuotes(['AAPL'], { refetchInterval: false, followTicks: false });
  }, { queryClient });

  onRender.mockClear();
  const liveTrade = { timestamp: Date.now(), price: 11 };
  await act(async () => {
    queryClient.setQueryData(key, { symbol: 'AAPL', price: 11, liveTrade });
    await told();
  });
  expect(onRender).not.toHaveBeenCalled();
  rerender();
  expect(result.current.quotes.AAPL?.price).toBe(11);

  fetchSnapshotBatch.mockResolvedValue({ snapshots: [{ symbol: 'AAPL', price: 12 }] });
  act(() => { result.current.refetch(); });
  await waitFor(() => expect(result.current.quotes.AAPL?.price).toBe(12));
});

it('renders a list that ignores ticks for a poll made under another spelling', async () => {
  const queryClient = new QueryClient();
  queryClient.setQueryData(queryKeys.quote.detail('600519.SH'), { symbol: '600519.SH', price: 10 });
  const { result } = renderHookWithProviders(() => useQuotes(['600519.SH'], { refetchInterval: false, followTicks: false }), { queryClient });

  fetchSnapshotBatch.mockResolvedValue({ snapshots: [{ symbol: '600519.SH', requested: ['600519.SS'], price: 12 }] });
  renderHookWithProviders(() => useQuotes(['600519.SS'], { refetchInterval: false }), { queryClient });
  await waitFor(() => expect(result.current.quotes['600519.SH']?.price).toBe(12));
});

it('does not render a list for the trades of a symbol REST does not know', async () => {
  const queryClient = new QueryClient();
  // Answered a while ago, or a write now would not show in its time.
  queryClient.setQueryData(queryKeys.quote.detail('ZZZZ'), null, { updatedAt: Date.now() - 1_000 });
  const onRender = vi.fn();
  const { result } = renderHookWithProviders(() => {
    onRender();
    return useQuotes(['ZZZZ'], { refetchInterval: false, followTicks: false });
  }, { queryClient });

  onRender.mockClear();
  await act(async () => {
    writeQuoteFromWs(queryClient, 'ZZZZ', { price: 11, change: 1, changePercent: 1, liveTrade: { timestamp: Date.now(), price: 11 } });
    await told();
  });
  expect(onRender).not.toHaveBeenCalled();
  expect(result.current.quotes.ZZZZ).toBeUndefined();
});

it('polls a symbol on its interval while two sockets write each second\'s trade to its row', async () => {
  vi.useFakeTimers();
  let volume = 0;
  fetchSnapshotBatch.mockImplementation(async () => ({ snapshots: [{ symbol: 'AAPL', price: 10, volume: ++volume }] }));
  const queryClient = new QueryClient();
  const symbols = ['AAPL'];
  const { result } = renderHookWithProviders(() => useQuotes(symbols, { refetchInterval: 60_000 }), { queryClient });

  const trade = () => writeQuoteFromWs(queryClient, 'AAPL', {
    price: 11, change: 1, changePercent: 1, liveTrade: { timestamp: Math.floor(Date.now() / 1_000) * 1_000, price: 11 },
  });
  const sockets = [setInterval(trade, 1_000), setTimeout(() => sockets.push(setInterval(trade, 1_000)), 150)];
  await act(() => vi.advanceTimersByTimeAsync(200_000));
  sockets.forEach(clearInterval);

  expect(fetchSnapshotBatch).toHaveBeenCalledTimes(4);
  expect(result.current.quotes.AAPL?.volume).toBe(4);
});
