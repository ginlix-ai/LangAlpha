import React from 'react';
import { describe, expect, it, vi, beforeEach } from 'vitest';
import { renderHook, waitFor, act } from '@testing-library/react';
import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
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
    await waitFor(() => expect(failed.result.current).toEqual({ account: expect.any(String), status: 'error', feed: null, error: null }), { timeout: 3000 });
  });
});
