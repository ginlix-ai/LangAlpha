/**
 * The posts of one place in a group chat, as its screen draws them: the chat
 * itself, or the comments under one of its messages (`parentId`). The newest
 * page first, older pages joined on as the reader scrolls up, the feed's
 * arrivals, and a send drawn at once under a stand-in until the server takes
 * it, then under the stand-in's key with its files drawn from this browser's
 * copies (`postSend`). A send that fails comes off the list, and the caller
 * gets the draft back.
 */
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { listPostComments, listThreadPosts, type PostsPage } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { comparePosts, mergePosts, postsAwaitingBot, postsKey, standInId, withNewestPage, type PostsWindow } from '@/lib/threadPosts';
import { callKey } from '@/lib/threadPostCalls';
import type { ThreadPost, UnseenComments } from '@/types/bots';
import type { JumpMiss } from '../chatView/useTurnJump';
import { useOpenCalls, type PlaceCalls } from './useOpenCalls';
import { useSentPosts, type PostDraft, type PostSender, type SendOutcome } from './postSend';

/** Messages a page reads. */
const POSTS_PAGE = 50;
/** Pages read back at most to find a quoted message. */
const REVEAL_PAGES = 20;

/** A message as the chat draws it: `key` stays the same from the moment it
 *  is sent, through the server's answer, so the row is never drawn anew. */
export interface ShownPost extends ThreadPost {
  key: string;
  /** Sent from here, not yet taken by the server. */
  pending?: boolean;
  /** Sent from here: this browser's copies of its files, by file id. */
  localFiles?: ReadonlyMap<string, File>;
}

const NO_POSTS: ShownPost[] = [];
const NO_UNSEEN: UnseenComments[] = [];
const NO_IDS: ReadonlySet<string> = new Set();

/** A message of the chat as its window holds it, watched, for a tab to draw at once. */
export function useChatPost(threadId: string, postId: string): ThreadPost | null {
  const qc = useQueryClient();
  const subscribe = useCallback((changed: () => void) => qc.getQueryCache().subscribe(changed), [qc]);
  return useSyncExternalStore(subscribe, () => qc.getQueryData<PostsWindow>(postsKey(threadId, null))?.posts.find((p) => p.post_id === postId) ?? null);
}

export function useGroupChatPosts({ threadId, parentId = null, sender }: {
  threadId: string;
  /** The message whose comments these are; none for the chat itself. */
  parentId?: string | null;
  sender: PostSender;
}) {
  const queryClient = useQueryClient();
  const key = postsKey(threadId, parentId);
  const openCalls = useOpenCalls(threadId, parentId);
  const read = useCallback(
    (options: { before?: string; limit: number; signal?: AbortSignal }): Promise<PostsPage & { post?: ThreadPost }> =>
      (parentId ? listPostComments(threadId, parentId, options) : listThreadPosts(threadId, options)),
    [threadId, parentId],
  );
  const query = useQuery({
    queryKey: key,
    queryFn: async ({ signal }): Promise<PostsWindow> => {
      const page = await read({ limit: POSTS_PAGE, signal });
      const was = queryClient.getQueryData<PostsWindow>(key);
      // Read again (a reconnect, a refocus), the older pages read stay.
      return withNewestPage(was, {
        posts: mergePosts([], page.posts),
        hasMore: page.hasMore,
        reads: (was?.reads ?? 0) + 1,
        ...(page.posts.length ? { readTo: page.posts[page.posts.length - 1].post_id } : {}),
        ...(page.unseenComments ? { unseenComments: page.unseenComments } : {}),
        ...(page.post ? { parent: page.post } : {}),
      });
    },
    // The feed brings each new message; a reconnect reads the newest again.
    staleTime: Infinity,
    retry: retryUnlessClientError,
  });

  // Older pages: one read at a time, each before the oldest message read.
  // Resolves whether it joined messages on.
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [olderFailed, setOlderFailed] = useState(false);
  const olderRef = useRef<Promise<boolean> | null>(null);
  const loadOlder = useCallback((): Promise<boolean> => {
    if (olderRef.current) return olderRef.current;
    const window = queryClient.getQueryData<PostsWindow>(key);
    if (!window?.hasMore || !window.posts.length) return Promise.resolve(false);
    setLoadingOlder(true);
    setOlderFailed(false);
    const before = window.posts[0].post_id;
    const reading = read({ before, limit: POSTS_PAGE })
      .then((page) => {
        let joined = false;
        queryClient.setQueryData<PostsWindow>(key, (now) => {
          // A window read anew meanwhile (a reconnect) may no longer reach the
          // post the page was read before; joined on there, it would leave a
          // gap no read fills. The page is dropped, and scrolling reads again.
          if (!now?.posts.some((p) => p.post_id === before)) return now;
          const posts = mergePosts(now.posts, page.posts);
          joined = posts !== now.posts;
          return { ...now, posts, hasMore: page.hasMore };
        });
        return joined;
      }, () => {
        setOlderFailed(true);
        return false;
      })
      .finally(() => {
        olderRef.current = null;
        setLoadingOlder(false);
      });
    olderRef.current = reading;
    return reading;
  }, [queryClient, key, read]);

  /** Reads back until `postId` is in the place (or is its message). Resolves
   *  `missing` once the place is read whole without it, and `failed` when a
   *  page did not arrive or it is further back than this reads. */
  const reveal = useCallback(async (postId: string): Promise<'shown' | JumpMiss> => {
    for (let page = 0; ; page++) {
      const window = queryClient.getQueryData<PostsWindow>(key);
      if (!window) return 'failed';
      if (window.parent?.post_id === postId || window.posts.some((p) => p.post_id === postId)) return 'shown';
      if (!window.hasMore) return 'missing';
      if (page === REVEAL_PAGES) return 'failed';
      if (!(await loadOlder()) && queryClient.getQueryData<PostsWindow>(key)?.hasMore) return 'failed';
    }
  }, [queryClient, key, loadOlder]);

  // Sends not yet taken by the server; once taken, what they draw with is the sender's.
  const [pending, setPending] = useState<readonly ShownPost[]>([]);
  const sent = useSentPosts(sender.sent);

  /** Sends a message to this place, drawn at once; resolves not ok, with it off the list, when it did not go. */
  const send = useCallback((draft: PostDraft): Promise<SendOutcome> => {
    const localFiles = draft.files?.length ? new Map(draft.files.map((f) => [f.attachmentId, f.file])) : undefined;
    return sender.send({ ...draft, parentId }, (post) => {
      const shown: ShownPost = { ...post, key: post.post_id, pending: true, ...(localFiles ? { localFiles } : {}) };
      setPending((list) => [...list, shown]);
      return () => setPending((list) => list.filter((p) => p !== shown));
    });
  }, [sender, parentId]);

  const posts = query.data?.posts;
  const readAgain = useCallback(
    () => queryClient.refetchQueries({ queryKey: postsKey(threadId, parentId), exact: true }),
    [queryClient, threadId, parentId],
  );
  const calls = useCallsReadAgain(openCalls, posts, query.data?.reads ?? 0, readAgain);
  const shown = useMemo((): ShownPost[] => {
    // A send the feed brought before the server answered it takes its
    // stand-in's row, so it is drawn once and never drawn anew.
    const waiting = new Map(pending.map((p) => [p.key, p]));
    const listed = (posts ?? []).map((p): ShownPost => {
      const mine = sent.get(p.post_id);
      const standIn = !mine && p.request_key ? waiting.get(standInId(p.request_key)) : undefined;
      const localFiles = mine?.localFiles ?? standIn?.localFiles;
      return { ...p, key: mine?.key ?? standIn?.key ?? p.post_id, ...(localFiles ? { localFiles } : {}) };
    });
    // Taken by the server and not yet drawn by the list, which the cache
    // tells a moment after: drawn from the send, so the row never blinks out.
    const last = posts?.[posts.length - 1];
    const ids = new Set(listed.map((p) => p.post_id));
    const landing = [...sent.values()]
      .filter(({ post }) => (post.parent_id ?? null) === parentId && !ids.has(post.post_id) && (!last || comparePosts(post, last) > 0))
      .sort((a, b) => comparePosts(a.post, b.post))
      .map(({ post, key, localFiles }): ShownPost => ({ ...post, key, ...(localFiles ? { localFiles } : {}) }));
    const saved = [...listed, ...landing];
    // A stand-in whose post is drawn already, under its key, is left out.
    const drawn = new Set(saved.map((p) => p.key));
    const all = [...saved, ...pending.filter((p) => !drawn.has(p.key))];
    return all.length ? all : NO_POSTS;
  }, [posts, sent, parentId, pending]);

  return {
    posts: shown,
    /** The bots at work on an answer here; `open` also holds a call just
     *  closed while the place is read again for its answer, and `refused`
     *  the viewer's calls whose turns were refused. */
    calls,
    /** For comments: the message they sit under. */
    parent: query.data?.parent ?? null,
    /** For the chat: messages with comments by others not opened yet. */
    unseenComments: query.data?.unseenComments ?? NO_UNSEEN,
    /** For the chat: the newest comment the feed brought. */
    latestComment: query.data?.latestComment ?? null,
    hasMore: !!query.data?.hasMore,
    isPending: query.isPending,
    isError: query.isError && !query.data,
    refetch: query.refetch,
    loadOlder,
    loadingOlder,
    olderFailed,
    reveal,
    send,
  };
}

/**
 * The calls as the pane reads them. One that closes with no answer from its
 * bot in the place may have had its answer's feed event lost on the way: the
 * place is read again, the call held open meanwhile, before the pane may say
 * the bot did not answer. Only a read that succeeds ends the hold; one that
 * fails leaves it until a later read of the place does. A hold lasts no longer
 * than the place is open and its post still waits in it. A call is one bot
 * on one message (`callKey`), so each bot a message called is held apart. A
 * call that closes refused is not held: it says why itself.
 */
function useCallsReadAgain(
  calls: PlaceCalls,
  posts: readonly ThreadPost[] | undefined,
  /** Reads of the place that came back (`PostsWindow.reads`). */
  reads: number,
  readAgain: () => Promise<unknown>,
): PlaceCalls {
  const [watch, setWatch] = useState({ open: calls.open, held: NO_IDS, reads });
  let next = watch;
  if (watch.reads !== reads) {
    // A read of the place came back: what it holds is the answer, or none.
    next = { ...next, reads, held: NO_IDS };
  }
  // After the release, so a call that closes as a read lands is still read for.
  if (watch.open !== calls.open) {
    const was = watch.open;
    const now = calls.open;
    const awaiting = was && now && posts ? postsAwaitingBot(posts) : null;
    // A refused call ended with its reason, not with an answer the feed may have lost.
    const closed = awaiting ? [...was!].filter((key) => !now!.has(key) && awaiting.has(key) && !calls.refused.has(key)) : [];
    next = { ...next, open: now, held: closed.length ? new Set([...next.held, ...closed]) : next.held };
  }
  // A post the window no longer holds (read anew without it) lets its holds go.
  if (next.held.size && posts) {
    const inWindow = new Set(posts.flatMap((p) => p.to_bots.map((bot) => callKey(p.post_id, bot.bot_id))));
    const kept = [...next.held].filter((key) => inWindow.has(key));
    if (kept.length !== next.held.size) next = { ...next, held: kept.length ? new Set(kept) : NO_IDS };
  }
  if (next !== watch) setWatch(next);
  const { held } = next;
  useEffect(() => {
    if (held.size) void readAgain();
  }, [held, readAgain]);
  return useMemo(() => {
    if (!held.size || !calls.open) return calls;
    const awaiting = postsAwaitingBot(posts ?? []);
    const still = [...held].filter((key) => awaiting.has(key));
    return still.length ? { ...calls, open: new Set([...calls.open, ...still]) } : calls;
  }, [calls, held, posts]);
}
