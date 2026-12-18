/**
 * A message's tab: the message, its comments and the box, which sends with
 * no `@` where the chain says; the line of a message about a place opens its file; Escape
 * leaves through the chat. The list is a stand-in: what is under test is
 * what the tab hands it.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import { postsKey, type PostsWindow } from '@/lib/threadPosts';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';
import { SharedThreadContext } from '../../messageList/SharedThreadContext';
import type { FileTab } from '../../filePanel/useFileTabs';
import { GroupChatPanelContext, type GroupChatPanelHost } from '../groupChatPanel';
import PostTabBody from '../PostTabBody';

const pane = vi.hoisted(() => ({ props: null as Record<string, unknown> | null }));
vi.mock('../PostsPane', () => ({
  PostsPane: (props: Record<string, unknown> & {
    place: { posts: ThreadPost[] };
    renderPost: (post: ThreadPost, ctx: object) => React.ReactNode;
  }) => {
    pane.props = props;
    return <div>{props.place.posts.map((p) => <div key={p.post_id}>{props.renderPost(p, { continues: false, awaiting: null, onOpenQuote: () => {} })}</div>)}</div>;
  },
}));

const ME = 'u-alan';
const brief: ThreadPostFile = { file_id: 'f1', name: 'brief.md', mime_type: 'text/markdown', size: 10 };
const message: ThreadPost = {
  post_id: 'm1', thread_id: 'g1', text: 'Notes', to_bot: null, created_at: '2026-12-16T15:00:00Z', files: [brief],
  author: { kind: 'member', user_id: 'u-bo', name: 'Bo' },
};
const comment = (id: string, author: ThreadPost['author'], extra: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: id, thread_id: 'g1', text: `said ${id}`, to_bot: null, created_at: '2026-12-16T15:01:00Z', parent_id: 'm1', author, ...extra,
});
const kit = { kind: 'bot' as const, user_id: ME, name: 'Alan', bot_id: 'kit', bot_name: 'Kit' };
const bo = { kind: 'member' as const, user_id: 'u-bo', name: 'Bo' };
const kitBot = { bot_id: 'kit', name: 'Kit', handle: 'kit', mine: true } as unknown as MentionBot;

const comments = vi.hoisted(() => ({ posts: [] as ThreadPost[] }));
vi.mock('../useGroupChatPosts', async (importOriginal) => ({
  ...await importOriginal<typeof import('../useGroupChatPosts')>(),
  useGroupChatPosts: () => ({ posts: comments.posts, parent: null, send: vi.fn(), isPending: false }),
}));

function host(extra: Partial<GroupChatPanelHost> = {}): GroupChatPanelHost {
  return {
    threadId: 'g1', workspaceId: 'ws', me: { user_id: ME, name: 'Alan' }, bots: [kitBot],
    sender: { send: vi.fn(), sent: { subscribe: () => () => {}, read: () => new Map() } },
    overlay: false, active: true, onShowing: vi.fn(),
    leavePost: vi.fn(), openMessage: vi.fn(), openPostFile: vi.fn(), openWorkspaceFile: vi.fn(), refreshFiles: vi.fn(),
    describeAway: () => null, ...extra,
  };
}
const tab: Extract<FileTab, { kind: 'post' }> = { id: 'tab-1', kind: 'post', threadId: 'g1', postId: 'm1', byName: 'Bo', mine: false };
const view = { me: { userId: ME, name: 'Alan' }, avatars: {}, names: {}, lastOthersTurn: -1, ownTurns: new Set<number>() };

function show(h: GroupChatPanelHost | null, tabs = { closeTab: vi.fn(), patchTab: vi.fn(), tabs: [tab] as FileTab[] }, shown = tab) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
  client.setQueryData<PostsWindow>(postsKey('g1', null), { posts: [message], hasMore: false });
  const out = render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <SharedThreadContext value={view}>
          <GroupChatPanelContext value={h}>
            <PostTabBody tab={shown} tabs={tabs} />
          </GroupChatPanelContext>
        </SharedThreadContext>
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { ...out, tabs };
}

afterEach(() => {
  comments.posts = [];
  pane.props = null;
});

describe('a message\'s tab', () => {
  it('draws the message as the lead, read from the chat', () => {
    show(host());
    expect(pane.props?.lead).toMatchObject({ post_id: 'm1', key: 'm1' });
    expect(pane.props?.kind).toBe('comments');
  });

  it('sends to my bot with no @ when it spoke last in the chain, past my own comments', () => {
    comments.posts = [comment('c1', kit), comment('c2', { kind: 'member', user_id: ME, name: 'Alan' })];
    show(host());
    expect(pane.props?.answersTo).toBe(kitBot);
  });

  it('sends to nobody once a teammate spoke after it', () => {
    comments.posts = [comment('c1', kit), comment('c2', bo)];
    show(host());
    expect(pane.props?.answersTo).toBeNull();
  });

  it('opens the file a message about a place is on from the line naming it', () => {
    const on = { post_id: 'm1', parent_id: null, author: message.author, created_at: message.created_at };
    const spot = { root_post_id: 'c1', file: brief, file_on: on, label: null, quote: 'CoWoS grows', anchor: null };
    comments.posts = [comment('c1', bo, { spot })];
    const h = host();
    show(h);
    const line = screen.getByTestId('spot-line');
    expect(line).toHaveTextContent('on brief.md: CoWoS grows');
    fireEvent.click(line);
    expect(h.openPostFile).toHaveBeenCalledWith(on, brief, { spot: 'c1' });
  });

  it('names no place on a comment of a message about one', () => {
    const spot = { root_post_id: 'm0', file: brief, file_on: null, label: null, quote: 'CoWoS grows', anchor: null };
    comments.posts = [comment('c1', bo, { spot })];
    show(host());
    expect(screen.queryByTestId('spot-line')).toBeNull();
  });

  it('says it is showing, and leaves through the chat on Escape', () => {
    const h = host();
    const { unmount, tabs } = show(h);
    expect(h.onShowing).toHaveBeenCalledWith(['m1']);
    fireEvent.keyDown(screen.getByTestId('post-tab'), { key: 'Escape' });
    expect(h.leavePost).toHaveBeenCalledWith('m1', expect.any(Function), true);
    (h.leavePost as ReturnType<typeof vi.fn>).mock.calls[0][1]();
    expect(tabs.closeTab).toHaveBeenCalledWith('tab-1');
    unmount();
    expect(h.onShowing).toHaveBeenLastCalledWith([]);
  });

  it('takes the ask it was opened with once, and none where it came forward another way', () => {
    const asked = show(host(), undefined, { ...tab, quote: null });
    expect(asked.tabs.patchTab).toHaveBeenCalledTimes(1);
    expect(asked.tabs.patchTab.mock.calls[0][0]).toBe('tab-1');
    asked.unmount();
    expect(show(host()).tabs.patchTab).not.toHaveBeenCalled();
  });

  it('draws nothing to act on where no group chat holds the panel', () => {
    show(null);
    expect(screen.getByTestId('post-tab-gone')).toBeInTheDocument();
  });
});
