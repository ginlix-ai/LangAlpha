import React from 'react';
import { afterEach, describe, expect, it, vi, beforeEach } from 'vitest';
import { renderHook, waitFor, act } from '@testing-library/react';
import { QueryClientProvider, type QueryClient, focusManager } from '@tanstack/react-query';
import type { ReplayFeed } from '../replayFeed';
import { createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import { TabFeedNotFound } from '@/lib/tabSources';

const { load } = vi.hoisted(() => ({ load: vi.fn() }));
vi.mock('virtual:packs/filePanel', () => ({
  default: [{ pack: 'finance', part: { tabs: {}, bodies: {}, sources: [{ kind: 'chart', name: 'backtest', load }] } }],
}));

import { useReplayFeed } from '../useReplayFeed';

const feed = (title: string): ReplayFeed => ({
  title, interval: '1day', start: 0, end: 1, symbols: ['AAPL'],
  fills: { time: [], symbol: [], qty: [] }, ledger: { time: [], equity: [] },
});
const ASK = { source: 'backtest', ref: 'run-12' };

function client(packs?: string[]): QueryClient {
  const c = createTestQueryClient();
  c.setQueryDefaults(queryKeys.features.list(), { gcTime: Infinity });
  if (packs) c.setQueryData(queryKeys.features.list(), { packs });
  return c;
}

const wrap = (c: QueryClient) => ({ children }: { children: React.ReactNode }) => <QueryClientProvider client={c}>{children}</QueryClientProvider>;

beforeEach(() => { load.mockReset(); });

describe('a replay feed', () => {
  it('reads the same ref in two workspaces as two feeds', async () => {
    load.mockImplementation((_ref: string, { workspaceId }: { workspaceId?: string }) => Promise.resolve(feed(`run in ${workspaceId}`)));
    const c = client(['finance']);
    const a = renderHook(() => useReplayFeed(ASK, 'ws-a'), { wrapper: wrap(c) });
    const b = renderHook(() => useReplayFeed(ASK, 'ws-b'), { wrapper: wrap(c) });
    await waitFor(() => expect(a.result.current?.feed?.title).toBe('run in ws-a'));
    await waitFor(() => expect(b.result.current?.feed?.title).toBe('run in ws-b'));
    expect(load).toHaveBeenCalledTimes(2);
    expect(a.result.current!.account).not.toBe(b.result.current!.account);
  });

  it('asks nothing until the server has said which packs it runs', async () => {
    load.mockResolvedValue(feed('run'));
    const c = client();
    const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    expect(result.current).toEqual({ account: expect.any(String), status: 'loading', feed: null });
    expect(load).not.toHaveBeenCalled();
    act(() => { c.setQueryData(queryKeys.features.list(), { packs: ['finance'] }); });
    await waitFor(() => expect(result.current?.status).toBe('ready'));
  });

  it('does not show a feed it read once its source is no longer offered', async () => {
    load.mockResolvedValue(feed('run'));
    const c = client(['finance']);
    const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(result.current?.status).toBe('ready'));
    act(() => { c.setQueryData(queryKeys.features.list(), { packs: [] }); });
    expect(result.current).toMatchObject({ status: 'error', feed: null });
  });

  it('refuses a feed naming one instrument twice in the chart\'s spelling, without asking again', async () => {
    load.mockResolvedValue({ ...feed('run'), symbols: ['700.HK', '0700.HK'] });
    const c = client(['finance']);
    const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(result.current).toEqual({ account: expect.any(String), status: 'error', feed: null, error: null }));
    expect(load).toHaveBeenCalledTimes(1);
  });

  it('carries the source\'s own words for a feed it does not have, and none for other failures', async () => {
    load.mockRejectedValueOnce(new TabFeedNotFound('run-12', 'Run 12 was deleted.'));
    const c = client(['finance']);
    const missing = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(missing.result.current).toEqual({ account: expect.any(String), status: 'error', feed: null, error: 'Run 12 was deleted.' }));
    expect(load).toHaveBeenCalledTimes(1);

    load.mockRejectedValueOnce(new TabFeedNotFound('run-14'));
    const wordless = renderHook(() => useReplayFeed({ ...ASK, ref: 'run-14' }, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(wordless.result.current).toEqual({ account: expect.any(String), status: 'error', feed: null, error: null }));

    load.mockRejectedValue(new Error('socket closed'));
    const failed = renderHook(() => useReplayFeed({ ...ASK, ref: 'run-13' }, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(failed.result.current).toEqual({ account: expect.any(String), status: 'error', feed: null, error: null, retry: expect.any(Function) }), { timeout: 3000 });
    // The one failure another ask can mend, and the reader may ask for it.
    load.mockReset().mockResolvedValue(feed('mended'));
    act(() => { failed.result.current!.retry!(); });
    await waitFor(() => expect(failed.result.current).toMatchObject({ status: 'ready' }));
  });
});

describe('a feed of an account still going on', () => {
  const open = (title: string, refresh = 30): ReplayFeed => ({ ...feed(title), open: { since: 1, asOf: 1, refresh } });

  afterEach(() => { vi.useRealTimers(); });

  it('is asked again by its own refresh, and not once it has stopped', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    load.mockResolvedValueOnce(open('first')).mockResolvedValueOnce(open('second')).mockResolvedValue(feed('settled'));
    const c = client(['finance']);
    const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(result.current?.feed?.title).toBe('first'));
    await act(async () => { await vi.advanceTimersByTimeAsync(29_000); });
    expect(load).toHaveBeenCalledTimes(1);
    await act(async () => { await vi.advanceTimersByTimeAsync(1_000); });
    await waitFor(() => expect(result.current?.feed?.title).toBe('second'));
    await act(async () => { await vi.advanceTimersByTimeAsync(30_000); });
    await waitFor(() => expect(result.current?.feed?.title).toBe('settled'));
    await act(async () => { await vi.advanceTimersByTimeAsync(120_000); });
    expect(load).toHaveBeenCalledTimes(3);
  });

  it('is asked again on coming back to the page, once its time has passed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    load.mockResolvedValueOnce(open('first', 600)).mockResolvedValue(open('second', 600));
    const c = client(['finance']);
    const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(result.current?.feed?.title).toBe('first'));
    const away = async (ms: number) => {
      act(() => focusManager.setFocused(false));
      await act(async () => { await vi.advanceTimersByTimeAsync(ms); });
      act(() => focusManager.setFocused(true));
      await act(async () => { await vi.advanceTimersByTimeAsync(10); });
    };
    await away(60_000);
    expect(load).toHaveBeenCalledTimes(1);
    // Past the tick at 600 s, which a page behind others skips, and well before the next.
    await away(600_000);
    expect(load).toHaveBeenCalledTimes(2);
    await waitFor(() => expect(result.current?.feed?.title).toBe('second'));
    focusManager.setFocused(undefined);
  });

  it('keeps what it had when asking again fails, and says so until an ask is answered', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    load.mockResolvedValueOnce(open('first', 10)).mockRejectedValue(new Error('socket closed'));
    const c = client(['finance']);
    const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
    await waitFor(() => expect(result.current?.feed?.title).toBe('first'));
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    await waitFor(() => expect(load.mock.calls.length).toBeGreaterThan(1));
    await act(async () => { await vi.advanceTimersByTimeAsync(5_000); });
    expect(result.current).toMatchObject({ status: 'ready', stale: true, feed: open('first', 10) });
    load.mockReset().mockResolvedValue(open('second', 10));
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000); });
    await waitFor(() => expect(result.current).toMatchObject({ status: 'ready', stale: false, feed: open('second', 10) }));
  });
});

it('keeps the object of an unchanged answer, and says when it came, so the bars are asked again', async () => {
  vi.useFakeTimers({ shouldAdvanceTime: true });
  // A new object each time, equal to the last.
  const open = (): ReplayFeed => ({ ...feed('run'), open: { since: 1, asOf: 1, refresh: 10 } });
  load.mockImplementation(() => Promise.resolve(open()));
  const c = client(['finance']);
  const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
  await waitFor(() => expect(result.current?.feed).toBeTruthy());
  const first = result.current!;
  await act(async () => { await vi.advanceTimersByTime(10_000); });
  await waitFor(() => expect(result.current!.updatedAt).toBeGreaterThan(first.updatedAt!));
  expect(load).toHaveBeenCalledTimes(2);
  expect(result.current!.feed).toBe(first.feed);
  vi.useRealTimers();
});

it('keeps the object of a finished feed read again unchanged, so its replay does not start over', async () => {
  load.mockImplementation(() => Promise.resolve(feed('run')));
  const c = client(['finance']);
  const { result } = renderHook(() => useReplayFeed(ASK, 'ws'), { wrapper: wrap(c) });
  await waitFor(() => expect(result.current?.feed).toBeTruthy());
  const first = result.current!.feed;
  await act(async () => { await c.refetchQueries({ queryKey: queryKeys.chartReplay.feed('ws', ASK.source, ASK.ref) }); });
  expect(load).toHaveBeenCalledTimes(2);
  await waitFor(() => expect(result.current!.feed).toBe(c.getQueryData(queryKeys.chartReplay.feed('ws', ASK.source, ASK.ref))));
  expect(result.current!.feed).toBe(first);
});
