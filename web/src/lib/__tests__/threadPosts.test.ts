import { describe, expect, it, vi } from 'vitest';
import { QueryClient, QueryObserver } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { applyPostFileEvent, applyThreadPostEvent, dropUnseenComments, foldComment, mergePosts, postsAwaitingBot, postsKey, putSpotPost, withNewestPage, type PostsWindow } from '../threadPosts';
import { callKey } from '@/lib/threadPostCalls';
import { storageUser } from '@/lib/userStorage';
import type { ThreadPost, ThreadPostComments } from '@/types/bots';

const ADA = { bot_id: 'b-ada', name: 'Ada', handle: 'ada' };

function memberPost(id: string, at: string, toBots: (typeof ADA)[] = [ADA]): ThreadPost {
  return {
    post_id: id, thread_id: 't1', text: 'redo the comps', to_bots: toBots, created_at: at,
    author: { kind: 'member', user_id: 'u-alan', name: 'Alan' },
  };
}

function botPost(id: string, at: string, botId: string | undefined = 'b-ada'): ThreadPost {
  return {
    post_id: id, thread_id: 't1', text: 'done', to_bots: [], created_at: at,
    author: { kind: 'bot', user_id: 'u-alan', name: 'Ada', bot_id: botId, bot_name: 'Ada', bot_handle: 'ada', owner_name: 'Alan' },
  };
}

describe('mergePosts', () => {
  it('keeps each post once, in time order, ties by id', () => {
    const a = memberPost('a', '2026-12-15T10:00:00Z');
    const b = botPost('b', '2026-12-15T10:01:00Z');
    const c = memberPost('c', '2026-12-15T10:01:00Z');
    expect(mergePosts([b], [c, a, b]).map((p) => p.post_id)).toEqual(['a', 'b', 'c']);
  });

  it('keeps the feed\'s request key on a post a list reads again without one', () => {
    const fed = { ...memberPost('a', '2026-12-15T10:00:00Z'), request_key: 'rk-a' };
    const listed = memberPost('a', '2026-12-15T10:00:00Z');
    const [merged] = mergePosts([fed], [{ ...listed, text: 'edited' }]);
    expect(merged).toMatchObject({ text: 'edited', request_key: 'rk-a' });
    expect(mergePosts([listed], [{ ...listed, request_key: 'rk-new' }])[0].request_key).toBe('rk-new');
  });

  it('hands back the same list when nothing is new', () => {
    const a = memberPost('a', '2026-12-15T10:00:00Z');
    const list = [a];
    expect(mergePosts(list, [a])).toBe(list);
  });
});

describe('postsAwaitingBot', () => {
  it("waits until the called bot's next post, and only for it", () => {
    const posts = [
      memberPost('m1', '2026-12-15T10:00:00Z'),
      botPost('r1', '2026-12-15T10:01:00Z'),
      memberPost('m2', '2026-12-15T10:02:00Z'),
      botPost('x', '2026-12-15T10:03:00Z', 'b-other'),
      memberPost('plain', '2026-12-15T10:04:00Z', []),
    ];
    expect([...postsAwaitingBot(posts)]).toEqual([callKey('m2', 'b-ada')]);
  });

  it('waits on each bot a post called apart, until that bot posts', () => {
    const rex = { bot_id: 'b-rex', name: 'Rex', handle: 'rex' };
    const posts = [memberPost('m1', '2026-12-15T10:00:00Z', [ADA, rex]), botPost('r1', '2026-12-15T10:01:00Z')];
    expect([...postsAwaitingBot(posts)]).toEqual([callKey('m1', 'b-rex')]);
    expect([...postsAwaitingBot(posts.slice(0, 1))]).toEqual([callKey('m1', 'b-ada'), callKey('m1', 'b-rex')]);
  });
});

describe('postsAwaitingBot for a message about a place in a file', () => {
  const spotFile = { file_id: 'f1', name: 'a.html', mime_type: 'text/html', size: 1 };
  const about = (id: string, comments?: ThreadPost['comments']): ThreadPost => ({
    ...memberPost(id, '2026-12-15T10:00:00Z'),
    spot: { root_post_id: id, file: spotFile, file_on: null, label: null, quote: 'q', anchor: null },
    ...(comments ? { comments } : {}),
  });
  const line = (people: ThreadPostComments['people']): ThreadPostComments => ({ count: people.length, last_at: '2026-12-15T10:02:00Z', last_post_id: 'c1', last_seq: 2, people });

  it('waits until the called bot is among its comments\' people', () => {
    expect([...postsAwaitingBot([about('s1')])]).toEqual([callKey('s1', 'b-ada')]);
    expect([...postsAwaitingBot([about('s1', line([{ kind: 'member', user_id: 'u-bo', name: 'Bo' }]))])]).toEqual([callKey('s1', 'b-ada')]);
    expect([...postsAwaitingBot([about('s1', line([botPost('x', '2026-12-15T10:02:00Z').author]))])]).toEqual([]);
  });

  it('is not cleared by the bot\'s post in the chat, nor does it clear another call', () => {
    const posts = [about('s1'), memberPost('m1', '2026-12-15T10:01:00Z'), botPost('r1', '2026-12-15T10:02:00Z')];
    expect([...postsAwaitingBot(posts)]).toEqual([callKey('s1', 'b-ada')]);
  });
});

describe('withNewestPage', () => {
  const ids = (w: PostsWindow) => w.posts.map((p) => p.post_id);

  it('keeps the older posts and the window\'s hasMore when the newest page overlaps what was read', () => {
    const window: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z'), memberPost('b', '2026-12-15T10:01:00Z')], hasMore: true, readTo: 'b' };
    const page: PostsWindow = { posts: [memberPost('b', '2026-12-15T10:01:00Z'), botPost('c', '2026-12-15T10:02:00Z')], hasMore: true, readTo: 'c' };
    const next = withNewestPage(window, page);
    expect(ids(next)).toEqual(['a', 'b', 'c']);
    expect(next.hasMore).toBe(true);
    expect(next.readTo).toBe('c');
  });

  it('replaces the window when the page reaches only a post the feed added past a gap', () => {
    // Read up to `a`; the feed missed some, then brought `b`; the page holds `b` but not `a`.
    const window: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z'), memberPost('b', '2026-12-15T10:05:00Z')], hasMore: true, readTo: 'a' };
    const page: PostsWindow = { posts: [memberPost('b', '2026-12-15T10:05:00Z'), botPost('c', '2026-12-15T10:06:00Z')], hasMore: true, readTo: 'c' };
    expect(withNewestPage(window, page)).toBe(page);
  });

  it('keeps the window\'s hasMore even when the page says there is no more', () => {
    const window: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z')], hasMore: true };
    const page: PostsWindow = { posts: [botPost('c', '2026-12-15T10:02:00Z')], hasMore: false };
    expect(withNewestPage(window, page)).toEqual({ posts: mergePosts(window.posts, page.posts), hasMore: true });
  });

  it('replaces the window when the page does not reach back into it', () => {
    const window: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z')], hasMore: false };
    const page: PostsWindow = { posts: [botPost('x', '2026-12-15T11:00:00Z'), botPost('y', '2026-12-15T11:01:00Z')], hasMore: true };
    expect(withNewestPage(window, page)).toBe(page);
  });

  it('keeps the feed\'s request keys whether the page reaches back or stands alone', () => {
    const fed = { ...memberPost('b', '2026-12-15T10:05:00Z'), request_key: 'rk-b' };
    const reaching: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z'), fed], hasMore: true, readTo: 'a' };
    const page: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z'), memberPost('b', '2026-12-15T10:05:00Z')], hasMore: true };
    expect(withNewestPage(reaching, page).posts[1].request_key).toBe('rk-b');
    // Read up to `a`, which the page no longer holds: it stands alone, keys kept.
    const alone: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z'), fed], hasMore: true, readTo: 'a' };
    const newest: PostsWindow = { posts: [memberPost('b', '2026-12-15T10:05:00Z'), botPost('c', '2026-12-15T10:06:00Z')], hasMore: true };
    const next = withNewestPage(alone, newest);
    expect(ids(next)).toEqual(['b', 'c']);
    expect(next.posts[0].request_key).toBe('rk-b');
  });

  it('takes the page when nothing was read yet', () => {
    const page: PostsWindow = { posts: [botPost('x', '2026-12-15T11:00:00Z')], hasMore: true };
    expect(withNewestPage(undefined, page)).toBe(page);
  });
});

describe('applyThreadPostEvent', () => {
  it("takes a post from an older server, whose one called bot is `to_bot` alone, as one with `to_bots`", () => {
    const qc = new QueryClient();
    qc.setQueryData<PostsWindow>(queryKeys.threadPosts.thread('t1'), { posts: [], hasMore: false });
    const { to_bots: _, ...older } = memberPost('m1', '2026-12-15T10:00:00Z');
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', workspace_id: 'w1', post: { ...older, to_bot: ADA } });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', workspace_id: 'w1', post: { ...older, post_id: 'm2', to_bot: null } });
    const window = qc.getQueryData<PostsWindow>(queryKeys.threadPosts.thread('t1'));
    expect(window?.posts.map((p) => p.to_bots)).toEqual([[ADA], []]);
  });

  it('adds the post to a window that was read, and leaves an unread one unread', () => {
    const qc = new QueryClient();
    qc.setQueryData<PostsWindow>(queryKeys.threadPosts.thread('t1'), { posts: [memberPost('m1', '2026-12-15T10:00:00Z')], hasMore: true });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', workspace_id: 'w1', post: botPost('r1', '2026-12-15T10:01:00Z') });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't2', workspace_id: 'w1', post: { ...botPost('r2', '2026-12-15T10:01:00Z'), thread_id: 't2' } });
    const window = qc.getQueryData<PostsWindow>(queryKeys.threadPosts.thread('t1'));
    expect(window?.posts.map((p) => p.post_id)).toEqual(['m1', 'r1']);
    expect(window?.hasMore).toBe(true);
    expect(qc.getQueryData(queryKeys.threadPosts.thread('t2'))).toBeUndefined();
  });

  it('reads only that workspace\'s group chat lists again, not its other thread lists', () => {
    const qc = new QueryClient();
    const chats = queryKeys.threads.groupChats('w1', false);
    const threads = queryKeys.threads.page('w1', 20);
    qc.setQueryData(chats, { threads: [], total: 0 });
    qc.setQueryData(threads, { threads: [], total: 0 });
    qc.setQueryData(queryKeys.threads.groupChats('w2', false), { threads: [], total: 0 });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', workspace_id: 'w1', post: botPost('r1', '2026-12-15T10:01:00Z') });
    expect(qc.getQueryState(chats)?.isInvalidated).toBe(true);
    expect(qc.getQueryState(threads)?.isInvalidated).toBe(false);
    expect(qc.getQueryState(queryKeys.threads.groupChats('w2', false))?.isInvalidated).toBe(false);
  });
});

function comment(id: string, seq: number, parentId = 'm1', by: ThreadPost['author'] = { kind: 'member', user_id: 'u-bo', name: 'Bo' }): ThreadPost {
  return { post_id: id, thread_id: 't1', seq, parent_id: parentId, text: 'agreed', to_bots: [], created_at: `2026-12-15T10:${String(seq).padStart(2, '0')}:00Z`, author: by };
}

describe('withNewestPage and comments', () => {
  it('keeps comments named new, and the newest comment read, across a read of the newest page', () => {
    const window: PostsWindow = {
      posts: [memberPost('a', '2026-12-15T10:00:00Z')],
      hasMore: false,
      unseenComments: [{ post_id: 'a', count: 2, first_seq: 5 }],
      latestComment: { post_id: 'c9', seq: 9 },
    };
    const page: PostsWindow = { posts: [memberPost('a', '2026-12-15T10:00:00Z')], hasMore: false, unseenComments: [{ post_id: 'b', count: 1, first_seq: 3 }] };
    const next = withNewestPage(window, page);
    expect(next.unseenComments).toEqual([{ post_id: 'b', count: 1, first_seq: 3 }, { post_id: 'a', count: 2, first_seq: 5 }]);
    expect(next.latestComment).toEqual({ post_id: 'c9', seq: 9 });
  });
});

describe('foldComment', () => {
  it('counts a comment once, and puts its writer first among at most three faces', () => {
    const ada: ThreadPost['author'] = { kind: 'bot', user_id: 'u-alan', name: 'Ada', bot_id: 'b-ada' };
    const kit: ThreadPost['author'] = { kind: 'bot', user_id: 'u-alan', name: 'Kit', bot_id: 'b-kit' };
    let line: ThreadPostComments | null = null;
    line = foldComment(line, comment('c1', 1));
    line = foldComment(line, comment('c2', 2, 'm1', ada));
    line = foldComment(line, comment('c3', 3, 'm1', kit));
    line = foldComment(line, comment('c4', 4));
    expect(line.count).toBe(4);
    expect(line.last_post_id).toBe('c4');
    expect(line.people.map((p) => p.bot_id ?? p.user_id)).toEqual(['u-bo', 'b-kit', 'b-ada']);
    expect(foldComment(line, comment('c4', 4))).toBe(line);
  });
});

describe('applyThreadPostEvent with a comment', () => {
  const parent = memberPost('m1', '2026-12-15T09:00:00Z');

  it('never draws a comment in the chat, and updates its message\'s line there', () => {
    const qc = new QueryClient();
    qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [parent], hasMore: false });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', post: comment('c1', 7) });
    const chat = qc.getQueryData<PostsWindow>(postsKey('t1', null));
    expect(chat?.posts.map((p) => p.post_id)).toEqual(['m1']);
    expect(chat?.posts[0].comments).toMatchObject({ count: 1, last_post_id: 'c1', last_seq: 7 });
    expect(chat?.unseenComments).toEqual([{ post_id: 'm1', count: 1, first_seq: 7 }]);
    expect(chat?.latestComment).toEqual({ post_id: 'c1', seq: 7 });
  });

  it('adds it to an open comments window, takes the feed\'s summary, and counts a repeat once', () => {
    const qc = new QueryClient();
    qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [parent], hasMore: false });
    qc.setQueryData<PostsWindow>(postsKey('t1', 'm1'), { posts: [], hasMore: false, parent });
    const summary: ThreadPostComments = { count: 4, last_at: '2026-12-15T10:07:00Z', last_post_id: 'c1', last_seq: 7, people: [] };
    const event = { type: 'thread_post', thread_id: 't1', post: { ...comment('c1', 7), parent_id: undefined }, parent: { post_id: 'm1', comments: summary } };
    applyThreadPostEvent(qc, event);
    applyThreadPostEvent(qc, event);
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', 'm1'))?.posts.map((p) => p.post_id)).toEqual(['c1']);
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', 'm1'))?.parent?.comments).toEqual(summary);
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', null))?.posts[0].comments).toEqual(summary);
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', null))?.unseenComments).toEqual([{ post_id: 'm1', count: 1, first_seq: 7 }]);
  });

  it('names nothing new for the reader\'s own comment, and forgets what was opened', () => {
    const qc = new QueryClient();
    qc.setQueryData<PostsWindow>(postsKey('t1', null), { posts: [parent], hasMore: false, unseenComments: [{ post_id: 'm1', count: 1, first_seq: 2 }] });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', post: comment('c2', 8, 'm1', { kind: 'member', user_id: storageUser() ?? '', name: 'Me' }) });
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', null))?.unseenComments).toEqual([{ post_id: 'm1', count: 1, first_seq: 2 }]);
    dropUnseenComments(qc, 't1', 'm1');
    expect(qc.getQueryData<PostsWindow>(postsKey('t1', null))?.unseenComments).toEqual([]);
  });
});

describe('a file put in the workspace', () => {
  it('is kept by its file id, whichever window holds its post, and outlives them', () => {
    const qc = new QueryClient();
    applyPostFileEvent(qc, { thread_id: 't1', workspace_id: 'w1', post_id: 'c1', parent_id: 's1', file_id: 'f1', workspace_path: 'a (2).pdf' });
    expect(qc.getQueryData(queryKeys.threadPostFiles.place('f1'))).toBe('a (2).pdf');
    expect(qc.getQueryCache().find({ queryKey: queryKeys.threadPostFiles.place('f1') })?.options.gcTime).toBe(Infinity);
  });

  it('marks nothing new and reads the workspace\'s files again', () => {
    const qc = new QueryClient();
    const post = memberPost('m1', '2026-12-16T10:00:00Z');
    const window: PostsWindow = { posts: [post], hasMore: false };
    qc.setQueryData<PostsWindow>(postsKey('t1', null), window);
    qc.setQueryData(queryKeys.workspaceFiles.workspace('w1'), { files: [] });
    applyPostFileEvent(qc, { thread_id: 't1', workspace_id: 'w1', post_id: 'm1', parent_id: null, file_id: 'f1', workspace_path: 'a.pdf' });
    expect(qc.getQueryData(postsKey('t1', null))).toBe(window);
    expect(qc.getQueryState(queryKeys.workspaceFiles.workspace('w1'))?.isInvalidated).toBe(true);
  });
});

describe('a post that comes while its place\'s first read is on its way', () => {
  function reading<T>(qc: QueryClient, queryKey: readonly unknown[], first: T, then: T) {
    let answer!: (value: T) => void;
    const queryFn = vi.fn().mockReturnValueOnce(new Promise<T>((resolve) => { answer = resolve; })).mockResolvedValue(then);
    const observer = new QueryObserver(qc, { queryKey, queryFn, staleTime: Infinity });
    const stop = observer.subscribe(() => {});
    return { queryFn, stop, answer: () => answer(first) };
  }

  it('reads the chat again once that read lands, so the post is not lost', async () => {
    const qc = new QueryClient();
    const key = postsKey('t1', null);
    const late = botPost('r1', '2026-12-15T10:01:00Z');
    const read = reading<PostsWindow>(qc, key, { posts: [], hasMore: false }, { posts: [late], hasMore: false });
    applyThreadPostEvent(qc, { type: 'thread_post', thread_id: 't1', post: late });
    read.answer();
    await vi.waitFor(() => expect(qc.getQueryData<PostsWindow>(key)?.posts.map((p) => p.post_id)).toEqual(['r1']));
    expect(read.queryFn).toHaveBeenCalledTimes(2);
    read.stop();
  });

  it('reads a file\'s spots again the same way', async () => {
    const qc = new QueryClient();
    const key = queryKeys.threadPosts.spots('t1', 's1', 'f1');
    const late = botPost('r1', '2026-12-15T10:01:00Z');
    const read = reading<ThreadPost[]>(qc, key, [], [late]);
    putSpotPost(qc, 't1', late, { fileId: 'f1' });
    read.answer();
    await vi.waitFor(() => expect(qc.getQueryData<ThreadPost[]>(key)?.map((p) => p.post_id)).toEqual(['r1']));
    read.stop();
  });
});
