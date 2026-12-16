/**
 * A thread's route by its handle (`/chat/t/nvda-margins-4821`), as an agent
 * links a thread it knows by its handle: the route reads the handle once and
 * shows the thread under its id, its query and fragment kept, so nothing past
 * the route reads a handle where an id goes. A handle that names no thread
 * leaves for the chat, as an unknown id does. A route by id asks nothing new.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor, act } from '@testing-library/react';
import { MemoryRouter, Routes, Route, useLocation, useNavigate, type NavigateFunction } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';

const WS = '11111111-1111-4111-8111-111111111111';
const ID = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
const HIT = { thread_id: ID, workspace_id: WS, handle: 'nvda-margins-4821', title: 'NVDA margins' };

const getThreadByHandle = vi.fn();
const threadLookups = vi.fn();

vi.mock('../utils/api', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../utils/api')>()),
  getThreadByHandle: (...args: unknown[]) => getThreadByHandle(...args),
}));
vi.mock('../components/ChatView', () => ({
  default: function ChatViewStub({ workspaceId, threadId, isActive }: { workspaceId: string; threadId: string; isActive: boolean }) {
    return <div data-testid="view" data-thread={threadId} data-workspace={workspaceId} data-active={isActive} />;
  },
}));
vi.mock('../utils/threadQueries', () => ({
  threadDetailQuery: (threadId: string) => ({
    queryKey: ['threads', 'detail', threadId],
    queryFn: () => {
      threadLookups(threadId);
      return new Promise(() => {});
    },
    retry: false,
  }),
}));
vi.mock('../components/ComputersDialogHost', () => ({ default: () => null }));
// Back can mount the gallery before the route assertion runs. Its computer
// queries belong to the gallery, not the route's status fan-out mock.
vi.mock('../components/WorkspaceGallery', () => ({ default: () => <div data-testid="gallery" /> }));
vi.mock('../hooks/useComputers', () => ({ useComputerStatusFanout: () => {} }));
vi.mock('../hooks/useWarmWorkspaceSandbox', () => ({ useWarmWorkspaceSandbox: () => false }));
vi.mock('@/lib/threadLifecycle/useActiveThreadPublisher', () => ({ useActiveThreadPublisher: () => {} }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('react-i18next', () => ({ useTranslation: () => ({ t: (key: string) => key }) }));
vi.mock('@/components/PageLoading/PageLoading', () => ({ default: () => <div data-testid="loading" /> }));

import ChatAgent from '../ChatAgent';

let navigate: NavigateFunction;
function Where() {
  const { pathname, search, hash, state } = useLocation();
  const nav = useNavigate();
  React.useEffect(() => {
    navigate = nav;
  });
  return <output data-testid="where" data-state={JSON.stringify(state)}>{pathname + search + hash}</output>;
}

function renderAt(path: string, setup?: (client: QueryClient) => void) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  setup?.(client);
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>
        <Where />
        <Routes>
          <Route path="/chat" element={<ChatAgent />} />
          <Route path="/chat/t/:threadId/:taskId" element={<ChatAgent />} />
          <Route path="/chat/t/:threadId" element={<ChatAgent />} />
          <Route path="/chat/:workspaceId" element={<ChatAgent />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const where = () => screen.getByTestId('where').textContent;
const views = () => screen.queryAllByTestId('view').map((el) => [el.dataset.thread, el.dataset.workspace]);

describe('a thread route by handle', () => {
  beforeEach(() => {
    getThreadByHandle.mockReset();
    threadLookups.mockReset();
    sessionStorage.clear();
  });

  it('shows the thread under its id, keeping the query and fragment, after one read', async () => {
    let answer!: (hit: typeof HIT) => void;
    getThreadByHandle.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    renderAt('/chat/t/nvda-margins-4821?file=a.md#turn-2');

    // The chat's loading state while the handle is read, and no view yet.
    expect(screen.getByTestId('loading')).toBeTruthy();
    expect(views()).toEqual([]);
    act(() => answer(HIT));

    await waitFor(() => expect(where()).toBe(`/chat/t/${ID}?file=a.md#turn-2`));
    expect(JSON.parse(screen.getByTestId('where').dataset.state!)).toEqual({ workspaceId: WS });
    expect(views()).toEqual([[ID, WS]]);
    expect(getThreadByHandle).toHaveBeenCalledTimes(1);
    expect(getThreadByHandle.mock.calls[0][0]).toBe('nvda-margins-4821');
    // Nothing read the handle as a thread id.
    expect(threadLookups).not.toHaveBeenCalled();
  });

  it('reads a handle in capitals as the server does, and keeps a task', async () => {
    getThreadByHandle.mockResolvedValue(HIT);
    renderAt('/chat/t/NVDA-Margins-4821/task-1');
    await waitFor(() => expect(where()).toBe(`/chat/t/${ID}/task-1`));
    expect(getThreadByHandle.mock.calls[0][0]).toBe('nvda-margins-4821');
  });

  it("asks nothing for a handle the person's own listed thread carries", async () => {
    renderAt('/chat/t/nvda-margins-4821', (client) => {
      client.setQueryData(queryKeys.user.me(), { user_id: 'me' });
      const mine = { ...HIT, shared: { created_by: { user_id: 'me', name: null }, shared_with_workspace: true, others_sent: false } };
      client.setQueryData(queryKeys.threads.page(WS, 20), { threads: [mine], total: 1, limit: 20, offset: 0 });
    });
    await waitFor(() => expect(where()).toBe(`/chat/t/${ID}`));
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });

  it('leaves for the chat on a handle that names no thread', async () => {
    getThreadByHandle.mockResolvedValue(null);
    renderAt('/chat/t/ghost-thread-9999');
    await waitFor(() => expect(where()).toBe('/chat'));
    expect(await screen.findByTestId('gallery')).toBeTruthy();
    expect(threadLookups).not.toHaveBeenCalled();
  });

  it('asks nothing new on a route by id', () => {
    renderAt(`/chat/t/${ID}`);
    expect(screen.queryByTestId('loading')).toBeNull();
    expect(threadLookups).toHaveBeenCalledWith(ID);
    expect(getThreadByHandle).not.toHaveBeenCalled();
  });

  it('opens a handle the chat navigates to in place', async () => {
    getThreadByHandle.mockResolvedValue(HIT);
    renderAt('/chat');
    act(() => {
      navigate('/chat/t/nvda-margins-4821');
    });
    await waitFor(() => expect(where()).toBe(`/chat/t/${ID}`));
    expect(views()).toEqual([[ID, WS]]);
  });

  it('goes back to the thread a link pushed it from when the handle names that thread', async () => {
    let answer!: (hit: typeof HIT) => void;
    getThreadByHandle.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    renderAt('/chat');
    act(() => {
      navigate(`/chat/t/${ID}`, { state: { workspaceId: WS } });
    });
    // The chip in that thread, clicked before its handle was read.
    act(() => {
      navigate('/chat/t/nvda-margins-4821', { state: { workspaceId: WS, fromThreadId: ID } });
    });
    act(() => answer(HIT));
    await waitFor(() => expect(where()).toBe(`/chat/t/${ID}`));
    // One entry for the thread, not two: Back leaves it.
    act(() => {
      navigate(-1);
    });
    await waitFor(() => expect(where()).toBe('/chat'));
  });

  it('keeps the open chats mounted while a handle is read, and after', async () => {
    const OTHER = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
    let answer!: (hit: typeof HIT) => void;
    getThreadByHandle.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    renderAt('/chat');
    act(() => {
      navigate(`/chat/t/${OTHER}`, { state: { workspaceId: WS } });
    });
    const open = screen.getByTestId('view');
    expect(open.dataset.thread).toBe(OTHER);

    act(() => {
      navigate('/chat/t/nvda-margins-4821');
    });
    expect(screen.getByTestId('loading')).toBeTruthy();
    expect(open.isConnected).toBe(true);
    expect(open.dataset.active).toBe('false');

    act(() => answer(HIT));
    await waitFor(() => expect(where()).toBe(`/chat/t/${ID}`));
    expect(open.isConnected).toBe(true);
    expect(views()).toEqual([[OTHER, WS], [ID, WS]]);
  });
});
