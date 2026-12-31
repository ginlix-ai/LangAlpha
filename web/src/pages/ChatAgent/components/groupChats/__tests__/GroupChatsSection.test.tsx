import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import type { GroupChat } from '@/types/groupChats';
import { loadCopy } from '@/i18n';
import { GroupChatsSection } from '../GroupChatsSection';

let access: { read: boolean; create: boolean };
let chats: GroupChat[];

vi.mock('../useGroupChats', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../useGroupChats')>()),
  useGroupChatAccess: () => access,
}));
vi.mock('../useGroupChatPages', () => ({
  useGroupChatPages: () => ({ chats, total: chats.length, isPending: false, isError: false, hasMore: false, loadingMore: false, loadMore: vi.fn() }),
}));
vi.mock('../../useThreadRowActions', () => ({
  useThreadRowActions: () => ({
    rename: vi.fn(), archive: vi.fn(), unarchive: vi.fn(), remove: vi.fn(), canDelete: () => false, dialogs: null,
  }),
}));
vi.mock('@/components/sharedWorkspaces/BotsPanelButton', () => ({ WorkspaceBotsButton: () => null }));
vi.mock('../NewGroupChatDialog', () => ({ default: () => null }));

const chat = (id: string, over: Partial<GroupChat> = {}): GroupChat => ({
  thread_id: id, workspace_id: 'w1', title: `Chat ${id}`, group_chat: true, ...over,
}) as GroupChat;

const last = (over: Partial<NonNullable<GroupChat['last_post']>> = {}): NonNullable<GroupChat['last_post']> => ({
  author_kind: 'member', author_name: 'Bo Bell', mine: false, text: 'numbers are in', created_at: '2026-12-15T10:00:00Z', ...over,
});

const section = (archived = false) =>
  render(<GroupChatsSection workspaceId="w1" workspaceName="Desk" archived={archived} onOpen={vi.fn()} />);

beforeEach(() => {
  access = { read: true, create: true };
  chats = [];
});

describe('GroupChatsSection', () => {
  it('renders nothing when the person may not read group chats', () => {
    access = { read: false, create: false };
    chats = [chat('t1')];
    section();
    expect(screen.queryByTestId('group-chats-section')).toBeNull();
  });

  it('renders nothing when there are no chats and the person may not make one', () => {
    access = { read: true, create: false };
    section();
    expect(screen.queryByTestId('group-chats-section')).toBeNull();
  });

  it('offers the first one to someone who may make it', () => {
    section();
    expect(screen.getByRole('heading', { name: 'Group chats' })).toBeInTheDocument();
    expect(screen.getByTestId('new-group-chat')).toHaveTextContent('New group chat');
    expect(screen.getByText('No group chats yet.')).toBeInTheDocument();
  });

  it('shows the rows and no button to someone who may only read', () => {
    access = { read: true, create: false };
    chats = [chat('t1'), chat('t2')];
    section();
    expect(screen.getAllByTestId('group-chat-row')).toHaveLength(2);
    expect(screen.queryByTestId('new-group-chat')).toBeNull();
  });

  it('reads a member\'s last message and the bot count at the row\'s end', () => {
    chats = [chat('t1', { last_post: last(), bot_count: 2 })];
    section();
    expect(screen.getByTestId('group-chat-row')).toHaveTextContent('Bo Bell: numbers are in');
    expect(screen.getByTestId('group-chat-bot-count')).toHaveTextContent('2 bots');
  });

  it('names the reader "You" on their own last message', () => {
    chats = [chat('t1', { last_post: last({ mine: true, author_name: 'Alan' }) })];
    section();
    expect(screen.getByTestId('group-chat-row')).toHaveTextContent('You: numbers are in');
  });

  it('says a last message that is a comment was one', () => {
    chats = [chat('t1', { last_post: last({ comment: true }) })];
    section();
    expect(screen.getByTestId('group-chat-row')).toHaveTextContent('Bo Bell commented: numbers are in');
  });

  it('reads a last message of files alone as its files, with a paperclip', async () => {
    await loadCopy(['bots']);
    chats = [chat('t1', { last_post: last({ text: '', file_names: ['deck.pdf', 'chart.png', 'q3.xlsx'], file_count: 5 }) })];
    section();
    const row = screen.getByTestId('group-chat-row');
    expect(row).toHaveTextContent('Bo Bell: deck.pdf, chart.png, q3.xlsx and 2 more');
    expect(within(row).getByTestId('group-chat-row-clip')).toBeTruthy();
  });

  it('draws no paperclip where the last message has words as well as files', () => {
    chats = [chat('t1', { last_post: last({ file_names: ['deck.pdf'], file_count: 1 }) })];
    section();
    expect(screen.getByTestId('group-chat-row')).toHaveTextContent('Bo Bell: numbers are in');
    expect(screen.queryByTestId('group-chat-row-clip')).toBeNull();
  });

  it('says so when a chat has no messages yet', () => {
    chats = [chat('t1')];
    section();
    expect(screen.getByTestId('group-chat-row')).toHaveTextContent('No messages yet');
  });

  it('marks a row with a message past the reader\'s cursor, and not a read one', () => {
    chats = [
      chat('t1', { latest_run_seq: 5, last_seen_run_seq: 4 }),
      chat('t2', { latest_run_seq: 5, last_seen_run_seq: 5 }),
    ];
    section();
    const [unread, read] = screen.getAllByTestId('group-chat-row');
    expect(within(unread).getByTestId('group-chat-unread')).toBeInTheDocument();
    expect(within(read).queryByTestId('group-chat-unread')).toBeNull();
  });

  it('shows no new button and an archived heading in the archived view', () => {
    chats = [chat('t1')];
    section(true);
    expect(screen.getByRole('heading', { name: 'Archived group chats' })).toBeInTheDocument();
    expect(screen.queryByTestId('new-group-chat')).toBeNull();
  });
});
