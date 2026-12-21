/**
 * A group chat's messages as the cache keeps them: one window per place, the
 * chat's own and each message's comments, the newest page read first and
 * older pages joined on as the reader scrolls up, in the server's order
 * (`created_at`, then `post_id`), each post once however it arrived (a page,
 * the send's answer, the feed). A comment never enters the chat's window: the
 * message it sits under carries a summary of them instead.
 */
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { callKey, noteCall } from '@/lib/threadPostCalls';
import { isGroupChatsKey } from '@/lib/threadRowActions';
import { storageUser } from '@/lib/userStorage';
import type { ThreadPost, ThreadPostAuthor, ThreadPostComments, UnseenComments } from '@/types/bots';

/** The posts read so far, and whether older ones are left to read. */
export interface PostsWindow {
  posts: ThreadPost[];
  hasMore: boolean;
  /** The chat's window: messages with comments by others not yet opened,
   *  oldest first, from the newest page's read and the feed since. */
  unseenComments?: UnseenComments[];
  /** The chat's window: the newest comment the feed brought, which may sit
   *  under a message not read yet; reading the chat reads up to it. */
  latestComment?: { post_id: string; seq: number };
  /** A comments window: the message they sit under. */
  parent?: ThreadPost;
  /** The newest post the last read of the newest page reached. A later read
   *  joins on only where it reaches back to this one: a post the feed added
   *  since may sit past posts it missed. */
  readTo?: string;
  /** How many reads of the newest page came back. Only a read sets it, never
   *  the feed or a send, so a change says the server was asked and answered. */
  reads?: number;
}

/**
 * A post as the app reads it, whatever server sent it: one from before
 * `to_bots` names its one called bot as `to_bot` alone. Every read of posts
 * passes through here, the page reads and the feed alike, so nothing past
 * them looks at `to_bot`.
 */
export function withCalledBots(post: ThreadPost): ThreadPost {
  if (Array.isArray(post.to_bots)) return post;
  const legacy = post as ThreadPost & { to_bots?: ThreadPost['to_bots'] | null };
  return { ...legacy, to_bots: legacy.to_bot ? [legacy.to_bot] : [] };
}

/** The id a send's stand-in is drawn under until the server has the post. */
export const standInId = (requestKey: string): string => `pending-${requestKey}`;

/** The files a post's message lists: not the one the place it is about is in,
 *  which the line over its words names already. */
export const listedFiles = (post: ThreadPost): ThreadPost['files'] =>
  (post.spot ? post.files?.filter((f) => f.file_id !== post.spot?.file?.file_id) : post.files);

/** Where a post is: the chat itself, or the comments under one message. */
export function postsKey(threadId: string, parentId: string | null): readonly unknown[] {
  return parentId ? queryKeys.threadPosts.comments(threadId, parentId) : queryKeys.threadPosts.thread(threadId);
}

const timeOf = (post: ThreadPost): number => {
  const ms = Date.parse(post.created_at);
  return Number.isFinite(ms) ? ms : 0;
};

/** The server's order: by time, ties by id, as its index reads them. */
export function comparePosts(a: ThreadPost, b: ThreadPost): number {
  return timeOf(a) - timeOf(b) || (a.post_id < b.post_id ? -1 : a.post_id > b.post_id ? 1 : 0);
}

/** `list` with `incoming` added, each post once (the newer copy wins), in order.
 *  The same array when nothing changed, so a repeat delivery renders nothing.
 *  A copy with no request key keeps the one the feed's copy brought, which
 *  still pairs a send in flight with its stand-in. */
export function mergePosts(list: readonly ThreadPost[] | undefined, incoming: readonly ThreadPost[]): ThreadPost[] {
  const byId = new Map((list ?? []).map((p) => [p.post_id, p]));
  let changed = !list;
  for (const post of incoming) {
    const was = byId.get(post.post_id);
    if (was === post) continue;
    byId.set(post.post_id, was?.request_key && !post.request_key ? { ...post, request_key: was.request_key } : post);
    changed = true;
  }
  if (!changed) return list as ThreadPost[];
  return [...byId.values()].sort(comparePosts);
}

/**
 * The window after the newest page is read again (a reconnect, a refocus).
 * Where the page reaches back into what was read, the older posts stay, so a
 * reader scrolled up keeps their place; where posts were missed between
 * them, the page stands alone and the older ones are read again on scroll.
 */
export function withNewestPage(window: PostsWindow | undefined, page: PostsWindow): PostsWindow {
  // What was named new stays named until it is opened: the read that named it
  // has moved the reader's cursor past it, so the server will not again.
  const held = window?.unseenComments?.length || window?.latestComment;
  const kept = !held ? page : {
    ...page,
    unseenComments: mergeUnseen(window?.unseenComments, page.unseenComments),
    ...(window?.latestComment ? { latestComment: window.latestComment } : {}),
  };
  if (!window?.posts.length || !page.posts.length) return kept;
  const reaches = !page.hasMore || (!!window.readTo && page.posts.some((p) => p.post_id === window.readTo));
  if (reaches) return { ...kept, posts: mergePosts(window.posts, page.posts), hasMore: window.hasMore };
  // Standing alone, the page still keeps the request keys the feed's copies brought.
  const ids = new Set(page.posts.map((p) => p.post_id));
  const keyed = window.posts.filter((p) => p.request_key && ids.has(p.post_id));
  return keyed.length ? { ...kept, posts: mergePosts(keyed, page.posts) } : kept;
}

function mergeUnseen(held: readonly UnseenComments[] | undefined, read: readonly UnseenComments[] | undefined): UnseenComments[] {
  if (!held?.length) return read ? [...read] : [];
  const byPost = new Map(held.map((u) => [u.post_id, u]));
  for (const u of read ?? []) {
    const was = byPost.get(u.post_id);
    byPost.set(u.post_id, was ? { ...u, count: Math.max(u.count, was.count), first_seq: Math.min(u.first_seq, was.first_seq) } : u);
  }
  return [...byPost.values()].sort((a, b) => a.first_seq - b.first_seq);
}

/** Adds posts to a place's window, where it is read; a window nobody read
 *  stays unread, and its first read brings them. */
export function putThreadPosts(qc: QueryClient, threadId: string, posts: readonly ThreadPost[], parentId: string | null = null): void {
  const key = postsKey(threadId, parentId);
  qc.setQueryData<PostsWindow>(key, (window) => {
    if (!window) return window;
    const next = mergePosts(window.posts, posts);
    return next === window.posts ? window : { ...window, posts: next };
  });
  readAgainAfterFirstRead(qc, key);
}

/** A post that comes while a place's first read is on its way has no window
 *  to go in, and that read may have been answered before the post was
 *  written: the place is read again once the read lands. */
function readAgainAfterFirstRead(qc: QueryClient, queryKey: readonly unknown[]): void {
  const query = qc.getQueryCache().find({ queryKey, exact: true });
  if (!query || query.state.data !== undefined || query.state.fetchStatus !== 'fetching') return;
  void query.promise?.then(() => qc.invalidateQueries({ queryKey, exact: true }), () => {});
}

/**
 * Adds a spot's post to every read of its file's spots, whichever post the
 * file is on, and takes out `drop` (a stand-in it replaces); `post` null
 * only drops. A file nobody has open is read whole when it is.
 */
export function putSpotPost(qc: QueryClient, threadId: string, post: ThreadPost | null, { fileId, drop }: { fileId: string; drop?: string }): void {
  const filters = { queryKey: queryKeys.threadPosts.allSpots(threadId), predicate: ({ queryKey }: { queryKey: readonly unknown[] }) => queryKey[queryKey.length - 1] === fileId };
  qc.setQueriesData<ThreadPost[]>(filters, (was) => {
    if (!was) return was;
    const kept = drop ? was.filter((p) => p.post_id !== drop) : was;
    return post ? mergePosts(kept, [post]) : kept;
  });
  if (post) for (const query of qc.getQueryCache().findAll(filters)) readAgainAfterFirstRead(qc, query.queryKey);
}

/** One writer, a person or one of their bots. */
function sameWriter(a: ThreadPostAuthor, b: ThreadPostAuthor): boolean {
  return a.kind === b.kind && a.user_id === b.user_id && (a.kind !== 'bot' || (a.bot_id ?? a.bot_handle) === (b.bot_id ?? b.bot_handle));
}

/** A message's comment line with one more comment on it. The same line when
 *  it already counts it (the feed's summary came first). */
export function foldComment(summary: ThreadPostComments | null | undefined, comment: ThreadPost): ThreadPostComments {
  const seq = comment.seq ?? 0;
  if (summary && seq && summary.last_seq >= seq) return summary;
  return {
    count: (summary?.count ?? 0) + 1,
    last_at: comment.created_at,
    last_post_id: comment.post_id,
    last_seq: seq || summary?.last_seq || 0,
    people: [comment.author, ...(summary?.people ?? []).filter((p) => !sameWriter(p, comment.author))].slice(0, 3),
  };
}

/** Sets the comment line of message `parentId`, in the chat's window and on
 *  its comments window, wherever they are read. */
export function setCommentSummary(
  qc: QueryClient,
  threadId: string,
  parentId: string,
  next: (was: ThreadPostComments | null | undefined) => ThreadPostComments,
): void {
  const patch = (post: ThreadPost) => {
    const comments = next(post.comments);
    return comments === post.comments ? post : { ...post, comments };
  };
  qc.setQueryData<PostsWindow>(postsKey(threadId, null), (window) => {
    if (!window) return window;
    let changed = false;
    const posts = window.posts.map((p) => {
      if (p.post_id !== parentId) return p;
      const patched = patch(p);
      changed ||= patched !== p;
      return patched;
    });
    return changed ? { ...window, posts } : window;
  });
  qc.setQueryData<PostsWindow>(postsKey(threadId, parentId), (window) => {
    if (!window?.parent) return window;
    const parent = patch(window.parent);
    return parent === window.parent ? window : { ...window, parent };
  });
}

/** The chat's window takes a comment it does not draw: the newest comment
 *  read, and, where someone else wrote it, its message named as having
 *  new comments until they are opened. */
function noteComment(qc: QueryClient, threadId: string, comment: ThreadPost, parentId: string): void {
  const me = storageUser();
  const mine = comment.author.kind === 'member' && !!me && comment.author.user_id === me;
  const seq = comment.seq;
  qc.setQueryData<PostsWindow>(postsKey(threadId, null), (window) => {
    if (!window) return window;
    // One the window has seen already: the feed delivers again on a reconnect.
    if (typeof seq === 'number' && window.latestComment && seq <= window.latestComment.seq) return window;
    let next = window;
    if (typeof seq === 'number') next = { ...next, latestComment: { post_id: comment.post_id, seq } };
    if (!mine) {
      const list = next.unseenComments ?? [];
      const was = list.find((u) => u.post_id === parentId);
      next = {
        ...next,
        unseenComments: was
          ? list.map((u) => (u === was ? { ...u, count: u.count + 1 } : u))
          : [...list, { post_id: parentId, count: 1, first_seq: seq ?? Number.MAX_SAFE_INTEGER }].sort((a, b) => a.first_seq - b.first_seq),
      };
    }
    return next;
  });
}

/** The comments under `parentId` are open: they are new no longer. */
export function dropUnseenComments(qc: QueryClient, threadId: string, parentId: string): void {
  qc.setQueryData<PostsWindow>(postsKey(threadId, null), (window) => {
    if (!window?.unseenComments?.some((u) => u.post_id === parentId)) return window;
    return { ...window, unseenComments: window.unseenComments.filter((u) => u.post_id !== parentId) };
  });
}

/** The feed's `thread_post`: `{thread_id, workspace_id, post, request_key}`,
 *  and for a comment `parent: {post_id, comments}`. A message goes into the
 *  chat's window; a comment into its message's comments window and that
 *  message's line, never the chat's list; a spot's post also onto its file's
 *  pins. The request key stays on the post, so a send the feed brings before
 *  its answer takes its stand-in's row rather than a second one. The
 *  workspace's group chat lists are read again for the row's last message,
 *  its place and its unread mark. */
export function applyThreadPostEvent(qc: QueryClient, raw: Record<string, unknown>): void {
  const given = raw.post as ThreadPost | undefined;
  const threadId = typeof raw.thread_id === 'string' ? raw.thread_id : given?.thread_id;
  if (!threadId || !given || typeof given.post_id !== 'string') return;
  const sent = withCalledBots(given);
  const post = typeof raw.request_key === 'string' ? { ...sent, request_key: raw.request_key } : sent;
  const parent = raw.parent as { post_id?: unknown; comments?: ThreadPostComments | null } | undefined;
  const parentId = post.parent_id ?? (typeof parent?.post_id === 'string' ? parent.post_id : null);
  if (parentId) {
    putThreadPosts(qc, threadId, [post], parentId);
    const summary = parent?.comments;
    setCommentSummary(qc, threadId, parentId, (was) => (summary && (!was || summary.last_seq >= was.last_seq) ? summary : foldComment(was, post)));
    noteComment(qc, threadId, post, parentId);
  } else {
    putThreadPosts(qc, threadId, [post]);
  }
  noteCall(qc, threadId, post);
  // A spot's post shows on its file too, wherever that is open.
  if (post.spot?.file) putSpotPost(qc, threadId, post, { fileId: post.spot.file.file_id });
  const workspaceId = typeof raw.workspace_id === 'string' ? raw.workspace_id : null;
  void qc.invalidateQueries({ queryKey: workspaceId ? queryKeys.threads.groupChatsIn(workspaceId) : queryKeys.threads.all, predicate: isGroupChatsQuery });
}

/** The feed's `thread_post_file`: the server put a post's file in the shared
 *  workspace's folder. Where is kept by the file's id, and the workspace's
 *  file list is read again. */
export function applyPostFileEvent(qc: QueryClient, raw: Record<string, unknown>): void {
  const { file_id: fileId, workspace_path: path } = raw;
  if (typeof fileId !== 'string' || typeof path !== 'string') return;
  setFilePlace(qc, fileId, path);
  if (typeof raw.workspace_id === 'string') void qc.invalidateQueries({ queryKey: queryKeys.workspaceFiles.workspace(raw.workspace_id) });
}

/** Says where in the workspace a post's file is, for every tab and copy of
 *  it, kept for the session: a file's place never changes back, and a Save
 *  offered again would write a second copy. */
export function setFilePlace(qc: QueryClient, fileId: string, path: string): void {
  qc.setQueryDefaults(queryKeys.threadPostFiles.places(), { gcTime: Infinity });
  qc.setQueryData(queryKeys.threadPostFiles.place(fileId), path);
}

const isGroupChatsQuery = ({ queryKey }: { queryKey: readonly unknown[] }) => isGroupChatsKey(queryKey);

/**
 * The calls of member posts still waiting on their bot, as `callKey`s: no
 * post by that bot after them yet, nor among the latest comments on them.
 * Each bot a post calls answers on its own, so one may wait while another
 * has answered. A bot that ends its turn without one leaves its call here for
 * good. A message about a place in a file is answered in its comments, so it
 * waits on those alone.
 */
export function postsAwaitingBot(posts: readonly ThreadPost[]): ReadonlySet<string> {
  const waiting = new Map<string, string[]>();
  const inComments: string[] = [];
  for (const post of posts) {
    if (post.author.kind === 'bot') {
      const botId = post.author.bot_id;
      if (botId) waiting.delete(botId);
      continue;
    }
    for (const bot of post.to_bots) {
      if (post.comments?.people.some((p) => p.kind === 'bot' && p.bot_id === bot.bot_id)) continue;
      const key = callKey(post.post_id, bot.bot_id);
      if (post.spot && !post.parent_id) inComments.push(key);
      else waiting.set(bot.bot_id, [...(waiting.get(bot.bot_id) ?? []), key]);
    }
  }
  return new Set([...waiting.values(), inComments].flat());
}
