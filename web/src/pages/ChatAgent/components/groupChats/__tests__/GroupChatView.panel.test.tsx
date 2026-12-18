/**
 * The workspace panel in a group chat: mounted as the workspace page mounts
 * it (no thread of its own), opened from the header, the message line and a
 * file chip; a message's comments open in its tab, and every way out of the
 * chat asks the panel's drafts first. The panel and the chat's lists are
 * stand-ins: what is under test is what the chat hands them.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useContext } from 'react';
import { act, fireEvent, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { postsKey, type PostsWindow } from '@/lib/threadPosts';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';
import { GroupChatPanelContext, type GroupChatPanelHost } from '../groupChatPanel';

const panel = vi.hoisted(() => ({ props: null as Record<string, unknown> | null, host: null as GroupChatPanelHost | null }));
vi.mock('../../FilePanel', () => ({
  default: function FilePanelStandIn(props: Record<string, unknown>) {
    panel.props = props;
    panel.host = useContext(GroupChatPanelContext);
    return <div data-testid="file-panel" />;
  },
}));

const mobile = vi.hoisted(() => ({ on: false }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => mobile.on }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'u-alan', name: 'Alan' } }) }));
vi.mock('@/hooks/useSharedWorkspaces', () => ({ useSharedEntry: () => ({ workspace: { name: 'Semis coverage' } }) }));
vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { computer_id: null } }) }));
vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => false }));
vi.mock('@/components/sharedWorkspaces/BotsPanelButton', () => ({ ChatBotsButton: () => null }));
vi.mock('@/components/Sidebar/SidebarReveal', () => ({ SidebarReveal: () => null }));
vi.mock('../../../hooks/useComputers', () => ({ useComputer: () => ({ data: null }) }));
vi.mock('../../../hooks/useComputerFolders', () => ({ useComputerFolders: () => null }));
vi.mock('../../../hooks/useSharedThreadView', () => ({
  useSharedThreadView: () => ({
    view: { me: { userId: 'u-alan', name: 'Alan' }, avatars: {}, names: {}, lastOthersTurn: -1, ownTurns: new Set() },
  }),
}));
vi.mock('../../chatView/usePanelFiles', () => ({
  usePanelFiles: ({ workspaceId }: { workspaceId: string }) => ({
    override: null, setOverride: vi.fn(), shownWorkspaceId: workspaceId, files: [], truncated: false, loading: false, error: null,
    refresh: vi.fn(),
    panelAccess: { readOnly: false, singleFileMode: false, isHome: false, onReturnHome: null, returnLabel: null, filesSource: null },
  }),
}));
vi.mock('../../useThreadRowActions', () => ({
  useThreadRowActions: () => ({ dialogs: null, rename: vi.fn(), archive: vi.fn(), remove: vi.fn(), canDelete: () => false }),
}));
vi.mock('../useGroupChatBots', () => ({
  useGroupChatBots: () => ({ mentionBots: [], directory: undefined, canCall: false, count: 0 }),
}));
vi.mock('../groupChatRead', () => ({ readGroupChat: vi.fn() }));

const pdf: ThreadPostFile = { file_id: 'f-pdf', name: 'deck.pdf', mime_type: 'application/pdf', size: 1500 };
const kitPost: ThreadPost = {
  post_id: 'p-kit', thread_id: 'g1', text: 'The plan is 141,600 wafers.', to_bot: null, created_at: '2026-12-16T15:57:00Z', seq: 1,
  author: { kind: 'bot', user_id: 'u-alan', name: 'Alan', bot_id: 'kit', bot_name: 'Kit' },
  comments: { count: 2, last_at: '2026-12-16T15:59:00Z', last_seq: 3, last_post_id: 'c2', people: [] },
  files: [pdf],
};
const boPost: ThreadPost = {
  post_id: 'p-bo', thread_id: 'g1', text: 'My notes.', to_bot: null, created_at: '2026-12-16T16:01:00Z', seq: 4,
  author: { kind: 'member', user_id: 'u-bo', name: 'Bo Bell' },
};
const html: ThreadPostFile = { file_id: 'f-plan', name: 'plan.html', mime_type: 'text/html', size: 900 };
// A message about a place in a file: its comments open that file at the place.
const spotPost: ThreadPost = {
  post_id: 'p-spot', thread_id: 'g1', text: 'Is this right?', to_bot: null, created_at: '2026-12-16T16:02:00Z', seq: 5,
  author: { kind: 'member', user_id: 'u-bo', name: 'Bo Bell' },
  comments: { count: 3, last_at: '2026-12-16T16:04:00Z', last_seq: 8, last_post_id: 'c9', people: [] },
  files: [html],
  spot: {
    root_post_id: 'p-spot', file: html, label: null, quote: 'CoWoS grows', anchor: null,
    file_on: { post_id: 'p-spot', parent_id: null, author: { kind: 'member', user_id: 'u-bo', name: 'Bo Bell' }, created_at: '2026-12-16T16:02:00Z' },
  },
};
const place = vi.hoisted(() => ({ unseen: [] as Array<{ post_id: string; count: number }>, withSpot: false }));
vi.mock('../useGroupChatPosts', () => ({
  useGroupChatPosts: () => ({
    posts: [kitPost, boPost, ...(place.withSpot ? [spotPost] : [])].map((p) => ({ ...p, key: p.post_id })),
    unseenComments: place.unseen,
    latestComment: null,
    calls: { here: [], under: () => [], open: new Set() },
    isPending: false,
    send: vi.fn(),
  }),
}));
// The chat's list, drawing each message as the chat asks it to.
vi.mock('../PostsPane', () => ({
  PostsPane: ({ place: p, renderPost, overlay }: {
    place: { posts: Array<ThreadPost & { key: string }> };
    renderPost: (post: ThreadPost & { key: string }, ctx: object) => React.ReactNode;
    overlay?: React.ReactNode;
  }) => (
    <div>
      {p.posts.map((post) => <div key={post.key}>{renderPost(post, { continues: false, awaiting: null, onOpenQuote: () => {} })}</div>)}
      {overlay}
    </div>
  ),
}));

import GroupChatView from '../GroupChatView';

let client: QueryClient;
beforeEach(() => {
  client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
  panel.props = null;
  panel.host = null;
  mobile.on = false;
  place.unseen = [];
  place.withSpot = false;
});
afterEach(() => vi.clearAllMocks());

function show(props: Partial<React.ComponentProps<typeof GroupChatView>> = {}) {
  const onBack = vi.fn();
  const view = render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <GroupChatView workspaceId="ws" threadId="g1" isActive onBack={onBack} {...props} />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { ...view, onBack };
}

const panelOpen = () => screen.findByTestId('file-panel');

describe('the group chat\'s workspace panel', () => {
  it('opens from the header as the workspace page mounts it, with no thread of its own', async () => {
    show();
    const toggle = screen.getByRole('button', { name: 'Workspace Files' });
    expect(toggle).toHaveAttribute('aria-pressed', 'false');
    fireEvent.click(toggle);
    await panelOpen();
    expect(panel.props).toMatchObject({
      workspaceId: 'ws', chatKey: 'g1', isActive: true, persistTabs: false, browserView: null, onAddContext: null, panelToggle: true,
    });
    expect(panel.props).not.toHaveProperty('threadId');
    // On a desktop the open panel draws the toggle in its own corner.
    expect(screen.queryByRole('button', { name: 'Workspace Files' })).toBeNull();
  });

  it('opens a message\'s comments in its tab, named for whose it is', async () => {
    show();
    fireEvent.click(screen.getByRole('button', { name: /2 comments/ }));
    await panelOpen();
    expect(panel.props?.target).toMatchObject({ kind: 'post', threadId: 'g1', postId: 'p-kit', byName: 'Kit', mine: false });
  });

  it('opens a message\'s file in a tab of its own, naming the message it came on', async () => {
    show();
    fireEvent.click(screen.getByRole('button', { name: 'Open deck.pdf' }));
    await panelOpen();
    expect(panel.props?.target).toMatchObject({
      kind: 'postFile', threadId: 'g1', postId: 'p-kit', messageId: 'p-kit', file: pdf, byName: 'Kit', comment: false,
    });
  });

  it('asks the message\'s tab to take focus, and hands its tabs the chat and its one sender', async () => {
    show();
    fireEvent.click(screen.getByRole('button', { name: /2 comments/ }));
    await panelOpen();
    expect(panel.props?.target).toMatchObject({ kind: 'post', postId: 'p-kit', quote: null });
    const host = panel.host!;
    expect(host.threadId).toBe('g1');
    expect(host.sender.send).toEqual(expect.any(Function));
  });

  it('opens a message a line names from what the chat has read', async () => {
    client.setQueryData<PostsWindow>(postsKey('g1', null), { posts: [kitPost], hasMore: false });
    show();
    fireEvent.click(screen.getByRole('button', { name: 'Workspace Files' }));
    await panelOpen();
    act(() => panel.host!.openMessage('p-kit'));
    expect(panel.props?.target).toMatchObject({ kind: 'post', postId: 'p-kit', byName: 'Kit' });
    act(() => panel.host!.openMessage('p-gone'));
    expect(panel.props?.target).toMatchObject({ kind: 'post', postId: 'p-gone', byName: null });
  });

  it('stops naming the new comments of the message whose tab is up', async () => {
    place.unseen = [{ post_id: 'p-kit', count: 2 }, { post_id: 'p-bo', count: 1 }];
    show();
    expect(screen.getByRole('button', { name: /3 new comments/ })).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Workspace Files' }));
    await panelOpen();
    act(() => panel.host!.onShowing(['p-kit']));
    expect(screen.getByRole('button', { name: /1 new comment/ })).toBeInTheDocument();
  });

  it('opens a message about a place in a file from its comments line, at that place', async () => {
    place.withSpot = true;
    show();
    fireEvent.click(screen.getByRole('button', { name: /3 comments/ }));
    await panelOpen();
    expect(panel.props?.target).toMatchObject({
      kind: 'postFile', threadId: 'g1', postId: 'p-spot', messageId: 'p-spot', file: html, byName: 'Bo Bell', comment: false, spot: 'p-spot',
    });
  });

  it('opens that file at the place from the new comments pill too', async () => {
    place.withSpot = true;
    place.unseen = [{ post_id: 'p-spot', count: 1 }];
    show();
    fireEvent.click(screen.getByTestId('new-comments-pill'));
    await panelOpen();
    expect(panel.props?.target).toMatchObject({ kind: 'postFile', postId: 'p-spot', file: html, spot: 'p-spot' });
  });

  it('opens a message older than the pages read from the new comments pill, by its id', async () => {
    place.unseen = [{ post_id: 'p-old', count: 2 }];
    show();
    fireEvent.click(screen.getByTestId('new-comments-pill'));
    await panelOpen();
    expect(panel.props?.target).toMatchObject({ kind: 'post', threadId: 'g1', postId: 'p-old', byName: null, mine: false });
  });

  it('leaves through the panel\'s drafts, and never past one the person keeps', async () => {
    const { onBack } = show();
    fireEvent.click(screen.getByRole('button', { name: 'Workspace Files' }));
    await panelOpen();
    const guard = vi.fn();
    act(() => (panel.props!.onLeaveGuardChange as (g: unknown) => void)(guard));
    fireEvent.click(screen.getByRole('button', { name: 'Back to threads' }));
    expect(guard).toHaveBeenCalledTimes(1);
    expect(onBack).not.toHaveBeenCalled();
    act(() => guard.mock.calls[0][0]());
    expect(onBack).toHaveBeenCalledTimes(1);
  });

  it('covers the chat on a phone, keeping the header\'s toggle', async () => {
    mobile.on = true;
    const { container } = show();
    fireEvent.click(screen.getByRole('button', { name: 'Workspace Files' }));
    await panelOpen();
    expect(container.querySelector('[data-side-panel]')).toHaveAttribute('data-side-panel', 'cover');
    expect(panel.props?.onToggleExpanded).toBeNull();
  });
});
