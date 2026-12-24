import type { ReactNode } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, renderHook, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { GroupChat, GroupChatsResponse } from '@/types/groupChats';
import { GroupChatsSection } from '../GroupChatsSection';
import { queryKeys } from '@/lib/queryKeys';
import { useGroupChatPages } from '../useGroupChatPages';
import { useGroupChats } from '../useGroupChats';

const listGroupChats = vi.fn();
// What the server holds, active and archived, newest activity first.
let server: { active: GroupChat[]; archived: GroupChat[] };

vi.mock('@/api/groupChats', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/groupChats')>()),
  listGroupChats: (...args: unknown[]) => listGroupChats(...args),
}));
vi.mock('@/hooks/useBotSeats', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useBotSeats')>()),
  useBotsInSharedAccess: () => ({ read: true, act: true }),
}));
vi.mock('@/hooks/useSharedWorkspaces', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useSharedWorkspaces')>()),
  useSharedEntry: () => ({ shared: { member_bots: true } }),
}));
vi.mock('../../useThreadRowActions', () => ({
  useThreadRowActions: () => ({
    rename: vi.fn(), archive: vi.fn(), unarchive: vi.fn(), remove: vi.fn(), canDelete: () => false, dialogs: null,
  }),
}));
vi.mock('@/components/sharedWorkspaces/BotsPanelButton', () => ({ WorkspaceBotsButton: () => null }));
vi.mock('../NewGroupChatDialog', () => ({ default: () => null }));

const chats = (prefix: string, n: number): GroupChat[] =>
  Array.from({ length: n }, (_, i) => ({ thread_id: `${prefix}${i}`, workspace_id: 'w1', title: `Chat ${prefix}${i}`, group_chat: true }) as GroupChat);

function serve({ limit, offset = 0, archived = false }: { limit: number; offset?: number; archived?: boolean }): GroupChatsResponse {
  const rows = archived ? server.archived : server.active;
  return { threads: rows.slice(offset, offset + limit), total: rows.length };
}

function wrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
}

const section = (archived = false) =>
  render(<GroupChatsSection workspaceId="w1" workspaceName="Desk" archived={archived} onOpen={vi.fn()} />, { wrapper: wrapper() });

const offsets = () => listGroupChats.mock.calls.map(([, opts]) => (opts as { offset: number }).offset);

beforeEach(() => {
  listGroupChats.mockReset();
  listGroupChats.mockImplementation((_ws: string, opts: Parameters<typeof serve>[0]) => Promise.resolve(serve(opts)));
  server = { active: chats('a', 120), archived: chats('z', 70) };
});

describe('GroupChatsSection paging', () => {
  it('offers more when the server holds more than the first page', async () => {
    section();
    expect(await screen.findAllByTestId('group-chat-row')).toHaveLength(50);
    expect(screen.getByTestId('group-chats-more')).toHaveTextContent('Show more');
    expect(listGroupChats).toHaveBeenCalledWith('w1', expect.objectContaining({ limit: 50, offset: 0, archived: false }));
  });

  it('reads the next page at the loaded count, appends it, and stops at the last', async () => {
    const user = userEvent.setup();
    section();
    await screen.findAllByTestId('group-chat-row');
    await user.click(screen.getByTestId('group-chats-more'));
    await waitFor(() => expect(screen.getAllByTestId('group-chat-row')).toHaveLength(100));
    expect(screen.getAllByTestId('group-chat-row')[50]).toHaveTextContent('Chat a50');
    await user.click(screen.getByTestId('group-chats-more'));
    await waitFor(() => expect(screen.getAllByTestId('group-chat-row')).toHaveLength(120));
    expect(offsets()).toEqual([0, 50, 100]);
    expect(screen.queryByTestId('group-chats-more')).toBeNull();
  });

  it('offers nothing more when the first page holds them all', async () => {
    server.active = chats('a', 3);
    section();
    expect(await screen.findAllByTestId('group-chat-row')).toHaveLength(3);
    expect(screen.queryByTestId('group-chats-more')).toBeNull();
  });

  it('pages the archived chats too', async () => {
    const user = userEvent.setup();
    section(true);
    expect(await screen.findAllByTestId('group-chat-row')).toHaveLength(50);
    await user.click(screen.getByTestId('group-chats-more'));
    await waitFor(() => expect(screen.getAllByTestId('group-chat-row')).toHaveLength(70));
    expect(listGroupChats.mock.calls.map(([, o]) => o as { offset: number; archived: boolean }))
      .toEqual([expect.objectContaining({ offset: 0, archived: true }), expect.objectContaining({ offset: 50, archived: true })]);
    expect(screen.queryByTestId('group-chats-more')).toBeNull();
  });

  it('shows a chat once when a new message moved it up between two page reads', async () => {
    const user = userEvent.setup();
    server.active = chats('a', 60);
    section();
    await screen.findAllByTestId('group-chat-row');
    // a55 has a new message: it goes first, and every row above it moves down one.
    server.active = [server.active[55], ...server.active.slice(0, 55), ...server.active.slice(56)];
    await user.click(screen.getByTestId('group-chats-more'));
    // The second page starts with a49 again, which the first page holds.
    await waitFor(() => expect(offsets()).toEqual([0, 50]));
    await waitFor(() => expect(screen.queryByTestId('group-chats-more')).toBeNull());
    const titles = screen.getAllByTestId('group-chat-row').map((row) => row.querySelector('button')?.textContent);
    expect(new Set(titles).size).toBe(titles.length);
    expect(titles.filter((title) => title === 'Chat a49')).toHaveLength(1);
  });
});

describe('two entries', () => {
  it('keeps the sidebar\'s first page apart from the page\'s paged list', async () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const shared = ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
    const sidebar = renderHook(() => useGroupChats('w1'), { wrapper: shared });
    const page = renderHook(() => useGroupChatPages('w1'), { wrapper: shared });
    await waitFor(() => expect(page.result.current.chats).toHaveLength(50));
    page.result.current.loadMore();
    await waitFor(() => expect(page.result.current.chats).toHaveLength(100));
    expect(page.result.current).toMatchObject({ total: 120, hasMore: true });
    expect(sidebar.result.current.chats).toHaveLength(50);
    expect(qc.getQueryData(queryKeys.threads.groupChats('w1', false))).toMatchObject({ total: 120 });
    expect(qc.getQueryData<{ pages: unknown[] }>(queryKeys.threads.groupChatPages('w1', false))?.pages).toHaveLength(2);
  });
});
