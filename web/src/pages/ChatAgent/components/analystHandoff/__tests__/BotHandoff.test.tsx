/**
 * A bot's hand-off rows name each thread by its handle, from the hand-off's
 * own result: nothing is read for a handle the result gave in full. A
 * placeholder, or no handle, is looked up through one reader every row
 * shares, and the real handle replaces the placeholder once it is known.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, screen, waitFor } from '@testing-library/react';
import { renderWithProviders, createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import { patchThreadHandle } from '@/lib/threadListCache';
import type { QueryClient } from '@tanstack/react-query';

const getThread = vi.fn();
vi.mock('../../../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../../utils/api')>()),
  getThread: (...args: unknown[]) => getThread(...args),
}));

import { BotHandoffBlock } from '../BotHandoff';
import type { HandoffView } from '../handoffModel';

const view = (i: number, more: Partial<HandoffView> = {}): HandoffView => ({
  id: `k-${i}`,
  phase: 'finished',
  task: `Task ${i}`,
  workspaceName: '',
  steered: false,
  read: true,
  threadId: `t-${i}`,
  ...more,
});

/** How many listeners the query cache has: a row subscribed on its own is one each. */
const cacheListeners = (client: QueryClient) =>
  (client.getQueryCache() as unknown as { listeners: Set<unknown> }).listeners.size;

const ROWS = 40;

beforeEach(() => {
  getThread.mockReset();
  getThread.mockReturnValue(new Promise(() => {}));
});

describe('BotHandoffBlock', () => {
  it("shows each thread's handle from its result, reading nothing and watching nothing", () => {
    const client = createTestQueryClient();
    const views = Array.from({ length: ROWS }, (_, i) => view(i, { handle: `launch-plan-${1000 + i}` }));
    renderWithProviders(<BotHandoffBlock views={views} />, { queryClient: client });
    expect(screen.getByText('launch-plan-1000')).toBeTruthy();
    expect(screen.getByText(`launch-plan-${1000 + ROWS - 1}`)).toBeTruthy();
    expect(getThread).not.toHaveBeenCalled();
    expect(cacheListeners(client)).toBe(0);
  });

  it('looks placeholders up through one shared reader', () => {
    const client = createTestQueryClient();
    client.setQueryData(queryKeys.threads.page('ws-1', 100), {
      threads: Array.from({ length: ROWS }, (_, i) => ({ thread_id: `t-${i}`, workspace_id: 'ws-1', handle: `named-${1000 + i}` })),
      total: ROWS, limit: 100, offset: 0,
    });
    const views = Array.from({ length: ROWS }, (_, i) => view(i, { handle: `thread-${1000 + i}`, handlePlaceholder: true }));
    renderWithProviders(<BotHandoffBlock views={views} />, { queryClient: client });
    expect(screen.getByText('named-1000')).toBeTruthy();
    expect(screen.queryByText('thread-1000')).toBeNull();
    expect(getThread).not.toHaveBeenCalled();
    expect(cacheListeners(client)).toBeLessThanOrEqual(1);
  });

  it('shows a placeholder until the real handle is known, then that', async () => {
    const client = createTestQueryClient();
    getThread.mockResolvedValue({ thread_id: 't-1', workspace_id: 'ws-1', handle: 'thread-4821' });
    renderWithProviders(<BotHandoffBlock views={[view(1, { handle: 'thread-4821', handlePlaceholder: true })]} />, { queryClient: client });
    expect(screen.getByText('thread-4821')).toBeTruthy();
    await waitFor(() => expect(getThread).toHaveBeenCalledTimes(1));
    act(() => patchThreadHandle(client, 't-1', 'launch-plan-4821'));
    await waitFor(() => expect(screen.getByText('launch-plan-4821')).toBeTruthy());
    expect(getThread).toHaveBeenCalledTimes(1);
  });

  it('looks up a thread whose result gave no handle', async () => {
    const client = createTestQueryClient();
    getThread.mockResolvedValue({ thread_id: 't-1', workspace_id: 'ws-1', handle: 'launch-plan-4821' });
    renderWithProviders(<BotHandoffBlock views={[view(1)]} />, { queryClient: client });
    await waitFor(() => expect(screen.getByText('launch-plan-4821')).toBeTruthy());
    expect(getThread).toHaveBeenCalledWith('t-1');
  });
});
