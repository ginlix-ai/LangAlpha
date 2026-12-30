/**
 * Leaving a workspace bot's work for a group chat when the chat's workspace is
 * lost or deleted: the thread is in the bot's workspace, which the viewer
 * still reaches, but holds what was said in the lost one.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, useLocation } from 'react-router';
import type { ReactNode } from 'react';
import { queryKeys } from '@/lib/queryKeys';
import { applySharedWorkspaceEvent, resyncSharedWorkspaces } from '@/lib/sharedWorkspaceFeed';

vi.mock('@/hooks/useSharedWorkspaces', () => ({ useSharedWorkspaces: () => ({ data: undefined, enabled: false }) }));
vi.mock('@/api/sharedWorkspaces', () => ({
  listSharedWorkspaces: vi.fn(async () => ({ workspaces: [{ workspace: { workspace_id: 'ws-bot' } }, { workspace: { workspace_id: 'ws-ops' } }], can_create: false })),
  getSharedStanding: vi.fn(async () => 'gone'),
}));
vi.mock('../../utils/api', () => ({ getThread: vi.fn(() => new Promise(() => {})) }));
import { useThreadRoute } from '../useThreadRoute';

const evict = vi.fn();
const view = (threadId: string) => ({ key: threadId, instanceId: 1, workspaceId: 'ws-bot', threadId, workspaceName: 'Bot home' });
const cache = { entries: [view('t-work'), view('t-other-work'), view('t-plain')], mounted: [], touch: vi.fn(), updateKey: vi.fn(), evict, keepOnlyIn: vi.fn() };
let qc: QueryClient;

function open(threadId: string) {
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={qc}><MemoryRouter initialEntries={[`/chat/t/${threadId}`]}>{children}</MemoryRouter></QueryClientProvider>
  );
  return renderHook(() => {
    useThreadRoute({ threadId, urlWorkspaceId: undefined, namedWorkspaceId: 'ws-bot', lastWorkspaceId: null, cache });
    return useLocation();
  }, { wrapper }).result;
}

beforeEach(() => {
  evict.mockClear();
  qc = new QueryClient();
  const detail = (id: string, chatIn: string | null) => qc.setQueryData(queryKeys.threads.detail(id), {
    thread_id: id, workspace_id: 'ws-bot', bot_chat: chatIn && { thread_id: 't-chat', title: 'Close', workspace_id: chatIn, workspace_name: null },
  });
  detail('t-work', 'ws-desk');
  detail('t-other-work', 'ws-ops');
  detail('t-plain', null);
});

describe("a bot's work for a group chat of a workspace the viewer lost", () => {
  it.each([
    ['removed', { type: 'shared_access_ended', workspace_id: 'ws-desk' }],
    ['deleted', { type: 'shared_workspace', change: 'deleted', workspace_id: 'ws-desk' }],
  ])('is left and its view dropped (%s)', (reason, event) => {
    const where = open('t-work');
    act(() => applySharedWorkspaceEvent(qc, event));
    expect(where.current.pathname).toBe('/chat');
    expect(where.current.state).toEqual({ sharedGone: reason });
    expect(evict).toHaveBeenCalledWith(new Set(['t-work']));
  });

  it('is left on a reconnect that missed the event, though no list was ever read', async () => {
    const where = open('t-work');
    await act(() => resyncSharedWorkspaces(qc));
    expect(where.current.pathname).toBe('/chat');
    expect(evict).toHaveBeenCalledExactlyOnceWith(new Set(['t-work']));
  });

  it('is dropped from behind another thread, which stays', () => {
    const where = open('t-plain');
    act(() => applySharedWorkspaceEvent(qc, { type: 'shared_access_ended', workspace_id: 'ws-desk' }));
    expect(where.current.pathname).toBe('/chat/t/t-plain');
    expect(evict).toHaveBeenCalledWith(new Set(['t-work']));
  });
});
