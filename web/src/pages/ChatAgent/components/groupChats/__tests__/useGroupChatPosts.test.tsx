import type { ReactNode } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { ThreadPost } from '@/types/bots';
import { applyThreadPostEvent, postsKey, type PostsWindow } from '@/lib/threadPosts';
import { queryKeys } from '@/lib/queryKeys';
import { callKey } from '@/lib/threadPostCalls';
import { usePostSender } from '../postSend';
import { useGroupChatPosts } from '../useGroupChatPosts';

const listThreadPosts = vi.fn();
const createThreadPost = vi.fn();
const listPostComments = vi.fn();
vi.mock('@/api/threadPosts', () => ({
  listThreadPosts: (...args: unknown[]) => listThreadPosts(...args),
  listPostComments: (...args: unknown[]) => listPostComments(...args),
  createThreadPost: (...args: unknown[]) => createThreadPost(...args),
  listOpenCalls: async () => [],
}));

const { toast } = vi.hoisted(() => ({ toast: vi.fn() }));
vi.mock('@/components/ui/use-toast', () => ({ toast, useToast: () => ({ toast }) }));

const ME = { user_id: 'alan', name: 'Alan' };

const post = (id: string, minute: number, text = id): ThreadPost => ({
  post_id: id, thread_id: 't1', text, to_bots: [], created_at: new Date(Date.UTC(2026, 11, 15, 10, minute)).toISOString(),
  author: { kind: 'member', user_id: 'bo', name: 'Bo' },
});

const ada: MentionBot = { bot_id: 'b-ada', name: 'Ada', handle: 'ada', ownerName: 'Alan', mine: true };

let qc: QueryClient;
const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>;
function place(parentId: string | null = null) {
  return renderHook(() => {
    const sender = usePostSender({ threadId: 't1', workspaceId: 'w1', me: ME });
    return useGroupChatPosts({ threadId: 't1', parentId, sender });
  }, { wrapper });
}
const setup = () => place();

beforeEach(() => {
  qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  listThreadPosts.mockReset();
  createThreadPost.mockReset();
  listPostComments.mockReset();
  listThreadPosts.mockResolvedValue({ posts: [post('p2', 2), post('p3', 3)], hasMore: true });
});

describe('useGroupChatPosts: reading', () => {
  it('reads the newest page first and returns its posts and hasMore', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    expect(listThreadPosts).toHaveBeenCalledWith('t1', expect.objectContaining({ limit: 50 }));
    expect(listThreadPosts.mock.calls[0][1].before).toBeUndefined();
    expect(result.current.posts.map((p) => p.post_id)).toEqual(['p2', 'p3']);
    expect(result.current.hasMore).toBe(true);
  });

  it('loads older posts before the oldest one and joins them in front', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    listThreadPosts.mockResolvedValueOnce({ posts: [post('p0', 0), post('p1', 1)], hasMore: false });
    await act(() => result.current.loadOlder());
    expect(listThreadPosts).toHaveBeenLastCalledWith('t1', expect.objectContaining({ before: 'p2' }));
    await waitFor(() => expect(result.current.posts.map((p) => p.post_id)).toEqual(['p0', 'p1', 'p2', 'p3']));
    expect(result.current.hasMore).toBe(false);
  });
});

describe('useGroupChatPosts: an older page and a window read anew', () => {
  it('drops an older page that lands after the window was read anew without its post', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    let land!: (page: unknown) => void;
    listThreadPosts.mockReturnValueOnce(new Promise((resolve) => { land = resolve; }));
    let loading!: Promise<boolean>;
    act(() => { loading = result.current.loadOlder(); });
    // A reconnect: the newest page, standing alone, no longer reaches p2.
    act(() => qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [post('p8', 8), post('p9', 9)], hasMore: true }));
    let joined: boolean | undefined;
    await act(async () => {
      land({ posts: [post('p0', 0), post('p1', 1)], hasMore: false });
      joined = await loading;
    });
    expect(joined).toBe(false);
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', null))).toMatchObject({ posts: [{ post_id: 'p8' }, { post_id: 'p9' }], hasMore: true });
  });
});

describe('useGroupChatPosts: a call that closes with no answer here', () => {
  const asked: ThreadPost = { ...post('p3', 3, '@ada look'), to_bots: [{ bot_id: 'b-ada', name: 'Ada', handle: 'ada' }] };
  const answer: ThreadPost = { ...post('p4', 4, 'done'), author: { kind: 'bot', user_id: 'alan', name: 'Alan', bot_id: 'b-ada', bot_name: 'Ada' } };
  const call = { post_id: 'p3', answered_in: null, bot: asked.to_bots[0], state: 'working' as const, since: asked.created_at };
  const ADA_ON_P3 = callKey('p3', 'b-ada');

  async function closeCall() {
    listThreadPosts.mockResolvedValue({ posts: [post('p2', 2), asked], hasMore: true });
    const { result } = setup();
    await waitFor(() => expect(result.current.calls.open).not.toBeNull());
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [call] }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true));
    let land!: (page: unknown) => void;
    let fail!: (error: unknown) => void;
    listThreadPosts.mockReturnValueOnce(new Promise((resolve, reject) => { land = resolve; fail = reject; }));
    // The bot answered, but the feed never brought its post here.
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [] }));
    await waitFor(() => expect(listThreadPosts).toHaveBeenCalledTimes(2));
    expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true);
    return { result, land, fail };
  }

  // A refusal, which the posts read does not try again.
  const refused = { response: { status: 409, data: {} } };

  it('reads the place again, holding the call open until the answer is in', async () => {
    const { result, land } = await closeCall();
    await act(async () => land({ posts: [post('p2', 2), asked, answer], hasMore: true }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(false));
    expect(result.current.posts.map((p) => p.post_id)).toEqual(['p2', 'p3', 'p4']);
  });

  it('lets the pane say so once the read holds no answer either', async () => {
    const { result, land } = await closeCall();
    await act(async () => land({ posts: [post('p2', 2), asked], hasMore: true }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(false));
    expect(listThreadPosts).toHaveBeenCalledTimes(2);
  });

  it('keeps holding when the read again fails, until a later read of the place comes back', async () => {
    const { result, fail } = await closeCall();
    await act(async () => fail(refused));
    await new Promise((r) => setTimeout(r, 0));
    expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true);
    listThreadPosts.mockResolvedValueOnce({ posts: [post('p2', 2), asked], hasMore: true });
    await act(async () => { await result.current.refetch(); });
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(false));
  });

  it('lets a hold go with its post when the window no longer holds it', async () => {
    const { result, fail } = await closeCall();
    await act(async () => fail(refused));
    await new Promise((r) => setTimeout(r, 0));
    expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true);
    act(() => qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [post('p8', 8)], hasMore: true }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(false));
  });

  it('holds each bot a post called apart: the one that closed, not the one still at work', async () => {
    const rex = { bot_id: 'b-rex', name: 'Rex', handle: 'rex' };
    const both: ThreadPost = { ...asked, to_bots: [...asked.to_bots, rex] };
    const rexCall = { ...call, bot: rex };
    listThreadPosts.mockResolvedValue({ posts: [post('p2', 2), both], hasMore: true });
    const { result } = setup();
    await waitFor(() => expect(result.current.calls.open).not.toBeNull());
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [call, rexCall] }));
    await waitFor(() => expect(result.current.calls.here.map((c) => c.bot.bot_id)).toEqual(['b-ada', 'b-rex']));
    expect([...result.current.calls.open!]).toEqual([ADA_ON_P3, callKey('p3', 'b-rex')]);
    listThreadPosts.mockReturnValueOnce(new Promise(() => {}));
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [rexCall] }));
    await waitFor(() => expect(listThreadPosts).toHaveBeenCalledTimes(2));
    expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true);
    expect(result.current.calls.here.map((c) => c.bot.bot_id)).toEqual(['b-rex']);
  });

  it('reads nothing again for a call that closes refused: it says why itself', async () => {
    listThreadPosts.mockResolvedValue({ posts: [post('p2', 2), asked], hasMore: true });
    const { result } = setup();
    await waitFor(() => expect(result.current.calls.open).not.toBeNull());
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [call] }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true));
    const refusal = { type: 'insufficient_credits', message: 'You are out of credits.' };
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [{ ...call, state: 'refused', refusal }] }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(false));
    expect(result.current.calls.refused.get(ADA_ON_P3)?.refusal).toEqual(refusal);
    expect(result.current.calls.here).toEqual([]);
    expect(listThreadPosts).toHaveBeenCalledTimes(1);
  });

  it('reads nothing again when the answer came with the call\'s end', async () => {
    listThreadPosts.mockResolvedValue({ posts: [post('p2', 2), asked], hasMore: true });
    const { result } = setup();
    await waitFor(() => expect(result.current.calls.open).not.toBeNull());
    act(() => qc.setQueryData(queryKeys.threadPosts.calls('t1'), { calls: [call] }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(true));
    act(() => applyThreadPostEvent(qc, { thread_id: 't1', post: answer }));
    await waitFor(() => expect(result.current.calls.open?.has(ADA_ON_P3)).toBe(false));
    expect(listThreadPosts).toHaveBeenCalledTimes(1);
  });
});

describe('useGroupChatPosts: sending', () => {
  it('posts a message with no bot, shows it at once as pending, then as saved with the same key', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    let finish!: (p: ThreadPost) => void;
    createThreadPost.mockReturnValueOnce(new Promise<ThreadPost>((resolve) => { finish = resolve; }));

    let sent!: Promise<unknown>;
    act(() => { sent = result.current.send({ text: 'hello', bots: [] }); });

    await waitFor(() => expect(result.current.posts).toHaveLength(3));
    const pending = result.current.posts[2];
    expect(pending).toMatchObject({ text: 'hello', pending: true });
    expect(createThreadPost).toHaveBeenCalledWith('t1', { text: 'hello', request_key: expect.any(String) });

    const saved: ThreadPost = { ...post('p9', 9, 'hello'), author: { kind: 'member', user_id: 'alan', name: 'Alan' } };
    await act(async () => { finish(saved); await sent; });

    await waitFor(() => expect(result.current.posts.find((p) => p.post_id === 'p9')).toBeDefined());
    const now = result.current.posts.filter((p) => p.text === 'hello');
    expect(now).toHaveLength(1);
    expect(now[0].pending).toBeFalsy();
    expect(now[0].key).toBe(pending.key);
  });

  it('keeps a sent message\'s row under its first key when another message is sent', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    const mine = (id: string, minute: number, text: string): ThreadPost => ({ ...post(id, minute, text), author: { kind: 'member', user_id: 'alan', name: 'Alan' } });
    createThreadPost.mockResolvedValueOnce(mine('p9', 9, 'one'));
    await act(async () => { await result.current.send({ text: 'one', bots: [] }); });
    await waitFor(() => expect(result.current.posts.find((p) => p.post_id === 'p9')).toBeDefined());
    const first = result.current.posts.find((p) => p.post_id === 'p9')!.key;
    expect(first).not.toBe('p9');
    createThreadPost.mockResolvedValueOnce(mine('p10', 10, 'two'));
    await act(async () => { await result.current.send({ text: 'two', bots: [] }); });
    await waitFor(() => expect(result.current.posts.find((p) => p.post_id === 'p10')).toBeDefined());
    expect(result.current.posts.find((p) => p.post_id === 'p9')!.key).toBe(first);
  });

  it('brings a bot that is not in the chat in with the post, and reads the seats again', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockResolvedValue(post('p9', 9));
    const seats = vi.spyOn(qc, 'invalidateQueries');
    let outcome: unknown;
    await act(async () => { outcome = await result.current.send({ text: 'hi @ada', bots: [{ ...ada, joins: true }] }); });
    expect(createThreadPost).toHaveBeenCalledWith('t1', expect.objectContaining({ bot_id: 'b-ada', join_bot: true }));
    expect(outcome).toMatchObject({ ok: true, post: { post_id: 'p9' } });
    expect(seats).toHaveBeenCalledWith({ queryKey: queryKeys.sharedWorkspaces.bots('w1') });
  });

  it('asks no seat for a bot already in the chat', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockResolvedValue(post('p9', 9));
    await act(async () => { await result.current.send({ text: 'hi', bots: [ada] }); });
    expect(createThreadPost.mock.calls[0][1]).not.toHaveProperty('join_bot');
  });

  it('names one bot as `bot_id`, which an older server takes too, and `bot_ids` only for two or more', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockResolvedValue(post('p9', 9));
    await act(async () => { await result.current.send({ text: 'hi', bots: [ada] }); });
    expect(createThreadPost).toHaveBeenLastCalledWith('t1', { text: 'hi', bot_id: 'b-ada', request_key: expect.any(String) });
  });

  it("draws each called bot in the stand-in with its own owner, not as the writer's", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    let finish!: (post: ThreadPost) => void;
    createThreadPost.mockReturnValueOnce(new Promise<ThreadPost>((resolve) => { finish = resolve; }));
    const sage: MentionBot = { bot_id: 'b-sage', name: 'Sage', handle: 'sage', ownerName: 'Acme', kind: 'workspace', ownerId: 'h-acme', homeWorkspace: { workspace_id: 'ws-acme', name: 'Acme' }, mine: true, yours: false };
    const kit: MentionBot = { bot_id: 'b-kit', name: 'Kit', handle: 'kit', ownerName: 'Bo', ownerId: 'u-bo', mine: true, yours: false };
    act(() => { void result.current.send({ text: 'compare', bots: [sage, kit] }); });
    const standIn = await waitFor(() => {
      const shown = result.current.posts.find((p) => p.pending);
      expect(shown).toBeDefined();
      return shown!;
    });
    expect(standIn.to_bots.map((b) => b.owner)).toEqual([
      { user_id: 'h-acme', name: 'Acme', kind: 'workspace', home_workspace: { workspace_id: 'ws-acme', name: 'Acme' } },
      { user_id: 'u-bo', name: 'Bo' },
    ]);
    await act(async () => { finish(post('p9', 9)); });
  });

  it('calls every bot the post names, in order, and seats the ones not in the chat', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockResolvedValue(post('p9', 9));
    const rex: MentionBot = { bot_id: 'b-rex', name: 'Rex', handle: 'rex', ownerName: 'Alan', mine: true, joins: true };
    await act(async () => { await result.current.send({ text: 'compare', bots: [rex, ada] }); });
    expect(createThreadPost).toHaveBeenCalledWith('t1', { text: 'compare', bot_ids: ['b-rex', 'b-ada'], join_bot: true, request_key: expect.any(String) });
  });

  it('sends the same words again under the same request key after a failure, and changed words under another', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockRejectedValueOnce(new Error('nope')).mockRejectedValueOnce(new Error('nope'))
      .mockResolvedValueOnce(post('p9', 9)).mockResolvedValueOnce(post('p10', 10));
    for (const text of ['hello', 'hello, page 4', 'hello', 'hello']) {
      await act(async () => { await result.current.send({ text, bots: [] }); });
    }
    const keys = createThreadPost.mock.calls.map((c) => c[1].request_key);
    expect(keys[1]).not.toBe(keys[0]);
    expect(keys[2]).toBe(keys[0]);
    // Taken once, the words are a new message.
    expect(keys[3]).not.toBe(keys[0]);
  });

  it("says a workspace bot the person may not call is not theirs to call, in the server's words, and reads the chat's bots again", async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    const message = 'That bot belongs to a workspace you are not in.';
    createThreadPost.mockRejectedValue({ response: { status: 403, data: { detail: { type: 'bot_not_for_you', message } } } });
    const invalidate = vi.spyOn(qc, 'invalidateQueries');
    const ledger = { ...ada, bot_id: 'b-ledger', name: 'Ledger', handle: 'ledger', ownerName: 'Desk', kind: 'workspace' as const, yours: false };
    let outcome: { ok: boolean } | undefined;
    await act(async () => { outcome = await result.current.send({ text: 'close the books', bots: [ledger] }); });
    expect(outcome).toMatchObject({ ok: false, filesGone: false });
    expect(toast).toHaveBeenCalledWith(expect.objectContaining({ title: "Couldn't send to Ledger. Your message is back in the box.", description: message }));
    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.sharedWorkspaces.bots('w1') });
  });

  it('resolves not ok when the post fails, and the pending message is gone', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockRejectedValue(new Error('nope'));
    let outcome: { ok: boolean; filesGone?: boolean } | undefined;
    await act(async () => { outcome = await result.current.send({ text: 'hello', bots: [] }); });
    expect(outcome).toMatchObject({ ok: false, filesGone: false });
    expect(result.current.posts.map((p) => p.post_id)).toEqual(['p2', 'p3']);
  });
});

describe('useGroupChatPosts: the feed ahead of the send\'s answer', () => {
  const deck = new File(['%PDF'], 'deck.pdf', { type: 'application/pdf' });
  const files = [{ file: deck, attachmentId: 'att-1', type: 'application/pdf' }];
  const mine = (id: string, minute: number, text: string, parentId?: string): ThreadPost => ({
    ...post(id, minute, text), author: { kind: 'member', user_id: 'alan', name: 'Alan' },
    files: [{ file_id: 'att-1', name: 'deck.pdf', mime_type: 'application/pdf', size: 4 }],
    ...(parentId ? { parent_id: parentId } : {}),
  });
  /** No two rows share a key, and the post shows once, under `key`. */
  const once = (posts: Array<{ key: string; text: string }>, text: string, key: string) => {
    expect(new Set(posts.map((p) => p.key)).size).toBe(posts.length);
    expect(posts.filter((p) => p.text === text).map((p) => p.key)).toEqual([key]);
  };

  async function race(parentId: string | null, { readAgain = false } = {}) {
    const { result } = place(parentId);
    await waitFor(() => expect(result.current.isPending).toBe(false));
    let finish!: (p: ThreadPost) => void;
    createThreadPost.mockReturnValueOnce(new Promise<ThreadPost>((resolve) => { finish = resolve; }));
    let sent!: Promise<unknown>;
    act(() => { sent = result.current.send({ text: 'hello', bots: [], files }); });
    await waitFor(() => expect(result.current.posts.some((p) => p.pending)).toBe(true));
    const standIn = result.current.posts.find((p) => p.pending)!;
    const requestKey = createThreadPost.mock.calls[0][1].request_key as string;

    const saved = mine('p9', 9, 'hello', parentId ?? undefined);
    act(() => applyThreadPostEvent(qc, { thread_id: 't1', workspace_id: 'w1', post: saved, request_key: requestKey, ...(parentId ? { parent: { post_id: parentId } } : {}) }));
    await waitFor(() => expect(result.current.posts.some((p) => p.post_id === 'p9')).toBe(true));
    once(result.current.posts, 'hello', standIn.key);
    expect(result.current.posts.find((p) => p.post_id === 'p9')?.localFiles?.get('att-1')).toBe(deck);
    if (readAgain) {
      // A reconnect reads the newest page again while the send is in flight: the list's copy has no key.
      const listCopy = { ...saved };
      listThreadPosts.mockResolvedValueOnce({ posts: [post('p2', 2), post('p3', 3), listCopy], hasMore: true });
      await act(async () => {
        await result.current.refetch();
        await new Promise((r) => setTimeout(r, 0));
      });
      // The window holds the list's copy now, with the feed's key kept on it.
      expect(qc.getQueryData<PostsWindow>(postsKey('t1', null))?.posts.find((p) => p.post_id === 'p9')?.request_key).toBe(requestKey);
      once(result.current.posts, 'hello', standIn.key);
    }

    await act(async () => { finish(saved); await sent; });
    once(result.current.posts, 'hello', standIn.key);
    await new Promise((r) => setTimeout(r, 0));
    once(result.current.posts, 'hello', standIn.key);
    expect(result.current.posts.find((p) => p.post_id === 'p9')?.pending).toBeFalsy();
  }

  it('draws a message the feed brings first under its stand-in, once', () => race(null));

  it('keeps it under its stand-in when the page is read again before the send\'s answer', () => race(null, { readAgain: true }));

  it('draws a comment the feed brings first under its stand-in, once', async () => {
    listPostComments.mockResolvedValue({ post: post('p3', 3), posts: [], hasMore: false });
    await race('p3');
  });

  it('keeps the key on the post from the feed only', () => {
    qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [], hasMore: false });
    applyThreadPostEvent(qc, { thread_id: 't1', post: post('p5', 5), request_key: 'rk-5' });
    applyThreadPostEvent(qc, { thread_id: 't1', post: post('p6', 6) });
    const posts = qc.getQueryData<PostsWindow>(postsKey('t1', null))!.posts;
    expect(posts.map((p) => p.request_key)).toEqual(['rk-5', undefined]);
  });
});

describe('useGroupChatPosts: files', () => {
  const deck = new File(['%PDF'], 'deck.pdf', { type: 'application/pdf' });
  const files = [{ file: deck, attachmentId: 'att-1', type: 'application/pdf' }];

  it('sends the attachment ids, and draws the files from the local copy while it goes and after', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    let finish!: (p: ThreadPost) => void;
    createThreadPost.mockReturnValueOnce(new Promise<ThreadPost>((resolve) => { finish = resolve; }));
    let sent!: Promise<unknown>;
    act(() => { sent = result.current.send({ text: '', bots: [], files }); });

    await waitFor(() => expect(result.current.posts).toHaveLength(3));
    expect(createThreadPost).toHaveBeenCalledWith('t1', { text: '', request_key: expect.any(String), attachment_ids: ['att-1'] });
    const pending = result.current.posts[2];
    expect(pending.files).toEqual([{ file_id: 'att-1', name: 'deck.pdf', mime_type: 'application/pdf', size: 4 }]);
    expect(pending.localFiles?.get('att-1')).toBe(deck);

    const saved: ThreadPost = {
      ...post('p9', 9, ''), author: { kind: 'member', user_id: 'alan', name: 'Alan' },
      files: [{ file_id: 'att-1', name: 'deck.pdf', mime_type: 'application/pdf', size: 4 }],
    };
    await act(async () => { finish(saved); await sent; });
    await waitFor(() => expect(result.current.posts.find((p) => p.post_id === 'p9')).toBeDefined());
    // No link to fetch for a file this browser still has.
    expect(result.current.posts.find((p) => p.post_id === 'p9')?.localFiles?.get('att-1')).toBe(deck);
  });

  it('says when the server no longer holds the files', async () => {
    const { result } = setup();
    await waitFor(() => expect(result.current.posts).toHaveLength(2));
    createThreadPost.mockRejectedValue({ response: { status: 409, data: { detail: { type: 'attachment_unavailable', message: 'A file attached to this message is no longer available to send.' } } } });
    let outcome: { ok: boolean; filesGone?: boolean } | undefined;
    await act(async () => { outcome = await result.current.send({ text: '', bots: [], files }); });
    expect(outcome).toMatchObject({ ok: false, filesGone: true });
    expect(result.current.posts.map((p) => p.post_id)).toEqual(['p2', 'p3']);
  });
});

describe('useGroupChatPosts: a message\'s comments', () => {
  const parent = post('p3', 3);

  const comments = () => place('p3');

  it('reads the comments of its message, with the message itself', async () => {
    listPostComments.mockResolvedValue({ post: parent, posts: [{ ...post('c1', 4), parent_id: 'p3' }], hasMore: false });
    const { result } = comments();
    await waitFor(() => expect(result.current.posts).toHaveLength(1));
    expect(listPostComments).toHaveBeenCalledWith('t1', 'p3', expect.objectContaining({ limit: 50 }));
    expect(listThreadPosts).not.toHaveBeenCalled();
    expect(result.current.parent?.post_id).toBe('p3');
  });

  it('sends a comment with its message and quote, and counts it on the message\'s line in the chat', async () => {
    qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [parent], hasMore: false });
    listPostComments.mockResolvedValue({ post: parent, posts: [], hasMore: false });
    const { result } = comments();
    await waitFor(() => expect(result.current.isPending).toBe(false));
    const saved: ThreadPost = { ...post('c9', 9, 'yes'), seq: 12, parent_id: 'p3', author: { kind: 'member', user_id: 'alan', name: 'Alan' } };
    createThreadPost.mockResolvedValue(saved);
    const quote = { post_id: 'p3', text: 'p3', whole: true, author: { kind: 'member' as const, user_id: 'bo', name: 'Bo' } };
    await act(async () => { await result.current.send({ text: 'yes', bots: [], quote }); });
    expect(createThreadPost).toHaveBeenCalledWith('t1', { text: 'yes', request_key: expect.any(String), parent_id: 'p3', quote: { post_id: 'p3' } });
    expect(result.current.posts.map((p) => p.post_id)).toEqual(['c9']);
    const chat = qc.getQueryData<PostsWindow>(postsKey('t1', null));
    expect(chat?.posts.map((p) => p.post_id)).toEqual(['p3']);
    expect(chat?.posts[0].comments).toMatchObject({ count: 1, last_post_id: 'c9', last_seq: 12 });
  });
});
