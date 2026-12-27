/**
 * A group chat's comment stores. On a message's file, the spots are posts:
 * read as one comment per message about a place, a new one a top-level
 * message naming the file and the anchor, a reply a comment on it shown at
 * once and taken back if refused, each calling the bot its box names. On a
 * workspace file, a comment is a new message with a copy of the file, which
 * then opens at the pin. A post the feed brings lands on the file's spots.
 */
import { act, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import { applyThreadPostEvent } from '@/lib/threadPosts';
import { queryKeys } from '@/lib/queryKeys';
import type { ArtifactCommentAnchor } from '@/types/api';
import type { ThreadPost } from '@/types/bots';
import type { StoreSending } from '../../viewers/html/comments/commentStore';
import { GroupChatPanelContext, type GroupChatPanelHost } from '../groupChatPanel';
import { usePostSender } from '../postSend';
import { isSpotComment, type SpotComment } from '../postSpots';
import { spotStore, useSpotRoots, workspaceFileStore, type SpotFile } from '../spotStores';

const api = vi.hoisted(() => ({ createThreadPost: vi.fn(), listPostFileSpots: vi.fn() }));
vi.mock('@/api/threadPosts', () => api);
const { toast } = vi.hoisted(() => ({ toast: vi.fn() }));
vi.mock('@/components/ui/use-toast', () => ({ toast }));

const ME = { user_id: 'u-me', name: 'Alan' };
const KIT: MentionBot = { bot_id: 'kit', name: 'Kit', handle: 'kit', ownerName: 'Alan', owner: null, mine: true, yours: true, joins: false } as unknown as MentionBot;
const ANCHOR: ArtifactCommentAnchor = { kind: 'text', quote: 'CoWoS grows', prefix: '', suffix: '' } as ArtifactCommentAnchor;
const SPOT: SpotFile = { threadId: 'g1', postId: 'm1', fileId: 'f1' };
const FILE = { file_id: 'f1', name: 'brief.md', mime_type: 'text/markdown', size: 10 };

let n = 0;
const at = () => `2026-12-16T15:${String(++n).padStart(2, '0')}:00Z`;
const spotOf = (root: string, anchor: ArtifactCommentAnchor | null = null) => ({ root_post_id: root, file: FILE, file_on: null, label: null, quote: 'CoWoS grows', anchor });
const memberPost = (id: string, extra: Partial<ThreadPost> = {}): ThreadPost => ({
  post_id: id, thread_id: 'g1', text: 'words', to_bots: [], created_at: at(), parent_id: null,
  author: { kind: 'member', user_id: ME.user_id, name: ME.name }, ...extra,
});
const botPost = (id: string, root: string): ThreadPost => ({
  post_id: id, thread_id: 'g1', text: 'answer', to_bots: [], created_at: at(), parent_id: root,
  author: { kind: 'bot', user_id: ME.user_id, name: ME.name, bot_id: 'kit', bot_name: 'Kit', bot_handle: 'kit' },
  spot: spotOf(root),
});

type Host = Omit<GroupChatPanelHost, 'sender'>;

function host(extra: Partial<Host> = {}): Host {
  return {
    threadId: 'g1', workspaceId: 'ws', me: ME, bots: [KIT], overlay: false, active: true, onShowing: vi.fn(),
    leavePost: vi.fn(), openMessage: vi.fn(), openPostFile: vi.fn(), openWorkspaceFile: vi.fn(), refreshFiles: vi.fn(),
    describeAway: () => null, ...extra,
  };
}

/** The chat around the panel: the host, with the chat's one sender. */
function Chat({ h, children }: { h: Host; children: ReactNode }) {
  const sender = usePostSender({ threadId: h.threadId, workspaceId: h.workspaceId, me: h.me });
  return <GroupChatPanelContext value={{ ...h, sender }}>{children}</GroupChatPanelContext>;
}

function mount<T>(use: () => T, h: Host = host()) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={qc}>
      <Chat h={h}>{children}</Chat>
    </QueryClientProvider>
  );
  return { qc, ...renderHook(use, { wrapper }) };
}

const spotsKey = queryKeys.threadPosts.spots('g1', 'm1', 'f1');
const calls = (sending: StoreSending) => sending.calls!;

afterEach(() => vi.clearAllMocks());

describe('the spots on a message\'s file', () => {
  const store = spotStore(SPOT);
  const ask = { workspaceId: 'ws', path: 'm1/f1', ensure: true, others: null };

  it('reads each message about a place as one comment, its bot\'s answers as the bot\'s, a call by name said', async () => {
    const root = memberPost('c1', { spot: spotOf('c1', ANCHOR), to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] });
    api.listPostFileSpots.mockResolvedValue([botPost('c2', 'c1'), root, memberPost('c3', { parent_id: 'c1', spot: spotOf('c1'), text: 'and this' })]);
    const { result } = mount(() => store.useComments(ask));
    await waitFor(() => expect(result.current.loaded).toBe(true));
    const [comment] = result.current.comments!;
    expect(isSpotComment(comment)).toBe(true);
    expect(comment).toMatchObject({ comment_id: 'c1', number: 1, anchor: ANCHOR, unread: 0 });
    expect(comment.messages.map((m) => [m.author, m.body])).toEqual([['user', '@kit words'], ['agent', 'answer'], ['user', 'and this']]);
    expect((comment as SpotComment).messages[1].bot).toMatchObject({ bot_id: 'kit', name: 'Kit' });
    expect(store.quoteOf?.(comment)).toBe('CoWoS grows');
  });

  it('opens a spot as a message of the chat, calling the bot its box names', async () => {
    api.listPostFileSpots.mockResolvedValue([]);
    api.createThreadPost.mockImplementation(async (_t, body) => memberPost('c9', { text: body.text, spot: spotOf('c9', ANCHOR) }));
    const { result } = mount(() => store.useSending({} as never));
    const create = (text: string, bots: MentionBot[]) => calls(result.current).create({ path: 'm1/f1', anchor: ANCHOR }, { text, bots });
    await act(() => create('look here', [KIT]));
    expect(api.createThreadPost).toHaveBeenLastCalledWith('g1', expect.objectContaining({
      text: 'look here', bot_id: 'kit', spot: { file_id: 'f1', anchor: ANCHOR }, request_key: expect.any(String),
    }));
    expect(api.createThreadPost.mock.calls[0][1]).not.toHaveProperty('parent_id');
    const made = await act(() => create('plain words', []));
    expect(api.createThreadPost).toHaveBeenLastCalledWith('g1', expect.objectContaining({ text: 'plain words' }));
    // A post calling nobody sends no bot_id or bot_ids, so a server older than them still takes it.
    expect(api.createThreadPost.mock.lastCall![1]).not.toHaveProperty('bot_ids');
    expect(api.createThreadPost.mock.lastCall![1]).not.toHaveProperty('bot_id');
    expect(made.comment_id).toBe('c9');
  });

  it('shows a reply at once, calls the bot its box names, and lands as the server\'s post', async () => {
    const root = memberPost('c1', { spot: spotOf('c1', ANCHOR) });
    api.listPostFileSpots.mockResolvedValue([root, botPost('c2', 'c1')]);
    let answer: (post: ThreadPost) => void = () => {};
    api.createThreadPost.mockImplementation(() => new Promise((resolve) => { answer = resolve; }));
    const { result, qc } = mount(() => ({ read: store.useComments(ask), send: store.useSending({} as never) }));
    await waitFor(() => expect(result.current.read.loaded).toBe(true));
    const chain = result.current.read.comments![0];

    let sent!: Promise<unknown>;
    act(() => { sent = calls(result.current.send).reply!(chain, { text: 'tighten it', bots: [KIT] }); });
    await waitFor(() => expect(qc.getQueryData<ThreadPost[]>(spotsKey)).toHaveLength(3));
    expect(qc.getQueryData<ThreadPost[]>(spotsKey)![2].post_id).toMatch(/^pending-/);
    expect(api.createThreadPost).toHaveBeenCalledWith('g1', expect.objectContaining({ text: 'tighten it', bot_id: 'kit', parent_id: 'c1' }));

    await act(async () => {
      answer(memberPost('c3', { text: 'tighten it', parent_id: 'c1', spot: spotOf('c1'), to_bots: [{ bot_id: 'kit', name: 'Kit', handle: 'kit' }] }));
      await sent;
    });
    const posts = qc.getQueryData<ThreadPost[]>(spotsKey)!;
    expect(posts.map((p) => p.post_id)).toEqual(['c1', 'c2', 'c3']);
    // Read as written: the rule sent it, so no `@kit` is added before it.
    expect(result.current.read.comments![0].messages[2].body).toBe('tighten it');
  });

  it('keeps a reply\'s row under its stand-in\'s key when the feed brings the same post', async () => {
    const root = memberPost('c1', { spot: spotOf('c1', ANCHOR) });
    api.listPostFileSpots.mockResolvedValue([root]);
    const saved = memberPost('c3', { text: 'tighten it', parent_id: 'c1', spot: spotOf('c1') });
    api.createThreadPost.mockResolvedValue(saved);
    const { result, qc } = mount(() => ({ read: store.useComments(ask), send: store.useSending({} as never) }));
    await waitFor(() => expect(result.current.read.loaded).toBe(true));
    await act(() => calls(result.current.send).reply!(result.current.read.comments![0], { text: 'tighten it', bots: [] }));
    await waitFor(() => expect(result.current.read.comments![0].messages).toHaveLength(2));
    const key = result.current.read.comments![0].messages[1].message_id;
    expect(key).toMatch(/^pending-/);
    act(() => applyThreadPostEvent(qc, { thread_id: 'g1', post: { ...saved } }));
    await waitFor(() => expect(qc.getQueryData<ThreadPost[]>(spotsKey)![1]).not.toBe(saved));
    expect(result.current.read.comments![0].messages[1].message_id).toBe(key);
  });

  it('draws a reply the feed brings before the send\'s answer once, under its stand-in\'s key', async () => {
    const root = memberPost('c1', { spot: spotOf('c1', ANCHOR) });
    api.listPostFileSpots.mockResolvedValue([root]);
    let answer: (post: ThreadPost) => void = () => {};
    api.createThreadPost.mockImplementation(() => new Promise((resolve) => { answer = resolve; }));
    const { result, qc } = mount(() => ({
      read: store.useComments(ask), tally: store.useTally({ workspaceId: 'ws', path: 'm1/f1', chart: false }), send: store.useSending({} as never),
    }));
    await waitFor(() => expect(result.current.read.loaded).toBe(true));
    let sent!: Promise<unknown>;
    act(() => { sent = calls(result.current.send).reply!(result.current.read.comments![0], { text: 'tighten it', bots: [] }); });
    await waitFor(() => expect(result.current.read.comments![0].messages).toHaveLength(2));
    const key = result.current.read.comments![0].messages[1].message_id;
    const requestKey = api.createThreadPost.mock.calls[0][1].request_key as string;

    const saved = memberPost('c3', { text: 'tighten it', parent_id: 'c1', spot: spotOf('c1') });
    act(() => applyThreadPostEvent(qc, { thread_id: 'g1', post: saved, request_key: requestKey, parent: { post_id: 'c1' } }));
    await waitFor(() => expect(qc.getQueryData<ThreadPost[]>(spotsKey)!.some((p) => p.post_id === 'c3')).toBe(true));
    expect(result.current.read.comments![0].messages.map((m) => m.message_id)).toEqual(['c1', key]);
    expect(result.current.tally.comments![0].messages).toHaveLength(2);

    await act(async () => { answer(saved); await sent; });
    expect(result.current.read.comments![0].messages.map((m) => m.message_id)).toEqual(['c1', key]);
  });

  it('keeps a reply that calls no bot among people, and takes a refused one back, keyed the same when tried again', async () => {
    const root = memberPost('c1', { spot: spotOf('c1', ANCHOR) });
    api.listPostFileSpots.mockResolvedValue([root, botPost('c2', 'c1')]);
    api.createThreadPost.mockRejectedValue(new Error('Request failed with status code 409'));
    const { result, qc } = mount(() => ({ read: store.useComments(ask), send: store.useSending({} as never) }));
    await waitFor(() => expect(result.current.read.loaded).toBe(true));
    const chain = result.current.read.comments![0];

    const reply = () => calls(result.current.send).reply!(chain, { text: 'between us', bots: [] });
    await expect(act(reply)).rejects.toThrow();
    expect(api.createThreadPost).toHaveBeenLastCalledWith('g1', expect.objectContaining({ parent_id: 'c1' }));
    expect(qc.getQueryData<ThreadPost[]>(spotsKey)!.map((p) => p.post_id)).toEqual(['c1', 'c2']);
    expect(toast).toHaveBeenCalledWith(expect.objectContaining({ variant: 'destructive' }));
    const first = api.createThreadPost.mock.calls[0][1].request_key;

    await expect(act(reply)).rejects.toThrow();
    expect(api.createThreadPost.mock.calls[1][1].request_key).toBe(first);
  });

  it('takes a post the feed brings onto the file\'s spots', async () => {
    api.listPostFileSpots.mockResolvedValue([memberPost('c1', { spot: spotOf('c1', ANCHOR) })]);
    const { result, qc } = mount(() => store.useComments(ask));
    await waitFor(() => expect(result.current.comments).toHaveLength(1));
    act(() => applyThreadPostEvent(qc, { thread_id: 'g1', post: botPost('c2', 'c1') }));
    await waitFor(() => expect(result.current.comments![0].messages).toHaveLength(2));
  });

  it('keeps a reply\'s words per spot, as the chat keeps a comment\'s', async () => {
    const chain = { comment_id: 'c1' } as SpotComment;
    const first = mount(() => store.useReplyDraft(chain));
    act(() => first.result.current[1]('half a thought'));
    first.unmount();
    // Saved shortly; the next mount reads what is waiting.
    const again = mount(() => store.useReplyDraft(chain));
    expect(again.result.current[0]).toBe('half a thought');
    act(() => again.result.current[1](''));
  });
});

describe('the messages about places in a file', () => {
  it('lists the top-level messages only, once read', async () => {
    api.listPostFileSpots.mockResolvedValue([
      memberPost('c1', { spot: spotOf('c1', ANCHOR) }), botPost('c2', 'c1'), memberPost('d1', { spot: spotOf('d1', ANCHOR) }),
    ]);
    const { result } = mount(() => useSpotRoots(SPOT));
    expect(result.current).toEqual([]);
    await waitFor(() => expect(result.current).toEqual(['c1', 'd1']));
  });
});

describe('a workspace file in a group chat', () => {
  it('lists none, and makes a comment a message with a copy of the file, opened at the pin', async () => {
    const store = workspaceFileStore('g1');
    const file = { file_id: 'fc', name: 'deck.md', mime_type: 'text/markdown', size: 10 };
    api.createThreadPost.mockResolvedValue({ ...memberPost('w1', { text: 'see this', spot: spotOf('w1', ANCHOR) }), files: [file] });
    const h = host();
    const { result } = mount(() => ({ read: store.useComments({} as never), send: store.useSending({} as never) }), h);
    expect(result.current.read.comments).toEqual([]);
    expect(store.drafts).toBe('group:g1');

    await act(() => calls(result.current.send).create({ path: 'results/deck.md', anchor: ANCHOR }, { text: 'see this', bots: [] }));
    expect(api.createThreadPost).toHaveBeenCalledWith('g1', expect.objectContaining({
      text: 'see this', workspace_file: { path: 'results/deck.md', anchor: ANCHOR },
    }));
    expect(api.createThreadPost.mock.calls[0][1]).not.toHaveProperty('parent_id');
    expect(h.openPostFile).toHaveBeenCalledWith(expect.objectContaining({ post_id: 'w1' }), file, { spot: 'w1' });
  });
});
