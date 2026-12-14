/**
 * Threads by their handles and handles by their threads: what the cache
 * already holds answers with no read; anything else is read once.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import React from 'react';
import { act, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { patchThreadHandle } from '@/lib/threadListCache';

const getThread = vi.fn();
const getThreadByHandle = vi.fn();
vi.mock('../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../utils/api')>()),
  getThread: (...args: unknown[]) => getThread(...args),
  getThreadByHandle: (...args: unknown[]) => getThreadByHandle(...args),
}));

import { threadByHandleQuery, useThreadByHandle, useThreadHandle } from '../useThreadHandles';

const LISTED = { thread_id: 't-listed', workspace_id: 'ws-1', title: 'NVDA margins', handle: 'nvda-margins-4821' };

function setup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(queryKeys.threads.page('ws-1', 20), { threads: [LISTED], total: 1, limit: 20, offset: 0 });
  const wrapper = ({ children }: { children: React.ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return { client, wrapper };
}

beforeEach(() => {
  getThread.mockReset();
  getThreadByHandle.mockReset();
});

describe('useThreadHandle', () => {
  it("takes a listed thread's handle from the list, with no read of its own", () => {
    const { wrapper } = setup();
    const { result } = renderHook(() => useThreadHandle('t-listed'), { wrapper });
    expect(result.current).toBe('nvda-margins-4821');
    expect(getThread).not.toHaveBeenCalled();
  });

  it('reads a thread no list holds, once, and follows a handle the feed writes later', async () => {
    const { client, wrapper } = setup();
    getThread.mockResolvedValue({ thread_id: 't-new', workspace_id: 'ws-2', title: null, handle: null });
    const { result } = renderHook(() => useThreadHandle('t-new'), { wrapper });
    expect(result.current).toBe('');
    await waitFor(() => expect(getThread).toHaveBeenCalledTimes(1));
    expect(getThread).toHaveBeenCalledWith('t-new');
    expect(result.current).toBe('');

    act(() => patchThreadHandle(client, 't-new', 'rates-outlook-1033'));
    await waitFor(() => expect(result.current).toBe('rates-outlook-1033'));
    expect(getThread).toHaveBeenCalledTimes(1);
  });

  it("follows a listed thread's handle when its title replaces the placeholder", async () => {
    const { client, wrapper } = setup();
    client.setQueryData(queryKeys.threads.page('ws-1', 20), {
      threads: [LISTED, { thread_id: 't-fresh', workspace_id: 'ws-1', title: null, handle: 'thread-4821' }],
      total: 2, limit: 20, offset: 0,
    });
    const { result } = renderHook(() => useThreadHandle('t-fresh'), { wrapper });
    expect(result.current).toBe('thread-4821');
    act(() => patchThreadHandle(client, 't-fresh', 'semis-capex-2210'));
    await waitFor(() => expect(result.current).toBe('semis-capex-2210'));
    expect(getThread).not.toHaveBeenCalled();
  });

  it('reads nothing for no thread', () => {
    const { wrapper } = setup();
    const { result } = renderHook(() => useThreadHandle(null), { wrapper });
    expect(result.current).toBe('');
    expect(getThread).not.toHaveBeenCalled();
  });
});

describe('useThreadByHandle', () => {
  const ME = 'user-me';
  const sharedRow = (threadId: string, starter: string) => ({
    thread_id: threadId, workspace_id: 'ws-shared', title: 'Shared', handle: 'launch-plan-4821',
    shared: { created_by: { user_id: starter, name: null }, shared_with_workspace: true, others_sent: false },
  });
  function inSharedWorkspace(...rows: ReturnType<typeof sharedRow>[]) {
    const { client, wrapper } = setup();
    client.setQueryData(queryKeys.user.me(), { user_id: ME });
    client.setQueryData(queryKeys.threads.page('ws-shared', 20), { threads: rows, total: rows.length, limit: 20, offset: 0 });
    return { client, wrapper };
  }

  it("answers a handle the person's own listed thread carries, in any case, with no read", () => {
    const { wrapper } = inSharedWorkspace(sharedRow('t-mine', ME));
    const { result } = renderHook(() => useThreadByHandle('Launch-Plan-4821'), { wrapper });
    expect(result.current).toEqual({ thread_id: 't-mine', workspace_id: 'ws-shared', handle: 'launch-plan-4821', title: 'Shared' });
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });

  it("asks the server when the listed thread is another member's, which may not be the one it names", async () => {
    const { wrapper } = inSharedWorkspace(sharedRow('t-theirs', 'user-other'));
    const own = { thread_id: 't-own', workspace_id: 'ws-1', handle: 'launch-plan-4821', title: 'Mine' };
    getThreadByHandle.mockResolvedValue(own);
    const { result } = renderHook(() => useThreadByHandle('launch-plan-4821'), { wrapper });
    expect(result.current).toBeNull();
    await waitFor(() => expect(result.current).toEqual(own));
    expect(getThreadByHandle).toHaveBeenCalledTimes(1);
  });

  it('asks the server when a listed row does not say whose it is', async () => {
    const { wrapper } = setup();
    getThreadByHandle.mockResolvedValue(null);
    const { result } = renderHook(() => useThreadByHandle('nvda-margins-4821'), { wrapper });
    await waitFor(() => expect(getThreadByHandle).toHaveBeenCalledTimes(1));
    expect(result.current).toBeNull();
  });

  it('keeps an answer fresh for a while, not for good', () => {
    expect(threadByHandleQuery('launch-plan-4821').staleTime).not.toBe(Infinity);
  });

  it('asks the server about a handle nothing holds, once', async () => {
    const { wrapper } = setup();
    const hit = { thread_id: 't-2', workspace_id: 'ws-2', handle: 'rates-outlook-1033', title: 'Rates' };
    getThreadByHandle.mockResolvedValue(hit);
    const { result } = renderHook(() => useThreadByHandle('rates-outlook-1033'), { wrapper });
    expect(result.current).toBeNull();
    await waitFor(() => expect(result.current).toEqual(hit));
    expect(getThreadByHandle).toHaveBeenCalledTimes(1);
  });

  it('asks nothing for no handle', () => {
    const { wrapper } = setup();
    const { result } = renderHook(() => useThreadByHandle(null), { wrapper });
    expect(result.current).toBeNull();
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });
});
