/**
 * The comment layer's stores in a group chat's panel (`CommentStore`). On a
 * file of a message, the spots are posts: a new comment is a message of the
 * chat about that place, a reply a comment on it, and everyone in the chat
 * sees them, each with the files its post carries, opened as in the chat.
 * On a file of the shared workspace, a comment becomes a new message
 * carrying a copy of the file, which then opens at the pin; the owner's own
 * comments on that file are not this chat's and do not show.
 *
 * Neither has the owner's records' moves (queue, send, resolve, edit,
 * delete, a destination): a comment is written in the chat's box, which
 * names the bots it calls (`SpotComposer`), and answered.
 */
import { use, useEffect, useMemo, useRef, useState, type Dispatch, type SetStateAction } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { listPostFileSpots } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { withCopy } from '@/i18n';
import { preloadableLazy } from '@/lib/lazyWithMotion';
import { draftKeys, readDraft, scheduleDraftSave } from '@/lib/composerDrafts';
import { queryKeys } from '@/lib/queryKeys';
import { putSpotPost } from '@/lib/threadPosts';
import type { ArtifactComment, ArtifactCommentMessage } from '@/types/api';
import type { ThreadPost } from '@/types/bots';
import type {
  CommentPlace, CommentStore, CommentTally, CommentWriter, StoreSending, StoredComments,
} from '../viewers/html/comments/commentStore';
import { PostFiles } from '../threadPosts/PostFiles';
import { GroupChatPanelContext, type GroupChatPanelHost } from './groupChatPanel';
import { useSentPosts, type SendOutcome } from './postSend';
import { isSpotComment, isSpotMessage, spotComment, spotComments } from './postSpots';
import { SpotBotMark } from './SpotBotMark';

/** A file of a group chat's post, whose spots a layer draws. */
export interface SpotFile {
  threadId: string;
  /** The post the file is on. */
  postId: string;
  fileId: string;
}

/** The layer's place for a post's file: its own kind, so no owner's record is ever looked up for it. */
export const spotPlace = (postId: string, fileId: string): CommentPlace => ({ kind: 'post', path: `${postId}/${fileId}` });

/** Loaded apart, as the layer is: the chat need not carry the comment box. Warmed as a layer takes a store. */
const SpotComposer = preloadableLazy(withCopy(() => import('./SpotComposer'), ['filePanel', 'pageViewer']));
const useWarmComposer = () => useEffect(() => {
  void SpotComposer.preload();
}, []);

const NONE: ArtifactComment[] = [];

/** Sends through the chat's sender; a refusal, already said, is thrown for the layer. */
async function sent(result: Promise<SendOutcome>): Promise<ThreadPost> {
  const outcome = await result;
  if (!outcome.ok) throw outcome.error;
  return outcome.post;
}

function useHost(): GroupChatPanelHost {
  const host = use(GroupChatPanelContext);
  if (!host) throw new Error('A group chat comment is written outside its chat.');
  return host;
}

/** The writer of an answer: the bot, by name and with its owner's badge. */
const WRITER: CommentWriter = {
  answerName: (t, message) => (isSpotMessage(message) && message.bot?.name) || t('bots:threadPost.aBot'),
  answerMark: (message) => isSpotMessage(message) && <SpotBotMark message={message} />,
};

/** A post's files under its words, drawn and opened as the chat's message draws them. */
function spotFiles(message: ArtifactCommentMessage) {
  if (!isSpotMessage(message) || !message.files.length) return null;
  const { post } = message;
  return <PostFiles threadId={post.thread_id} postId={post.post_id} post={post} files={message.files} />;
}

/** The spots on one file, as read and as the feed and sends from here add to them. */
function useSpotPosts(spot: SpotFile) {
  return useQuery({
    queryKey: queryKeys.threadPosts.spots(spot.threadId, spot.postId, spot.fileId),
    queryFn: ({ signal }) => listPostFileSpots(spot.threadId, spot.postId, spot.fileId, signal),
    // The feed brings each new post; a reconnect reads the chat again.
    staleTime: Infinity,
    retry: retryUnlessClientError,
  });
}

const NO_IDS: readonly string[] = [];
/** The messages about places in a file, by id, once read. */
export function useSpotRoots(spot: SpotFile): readonly string[] {
  const posts = useSpotPosts(spot).data;
  return useMemo(() => posts?.filter((p) => !p.parent_id).map((p) => p.post_id) ?? NO_IDS, [posts]);
}

/** The store over the spots on one file of a message. */
export function spotStore(spot: SpotFile): CommentStore {
  const path = spotPlace(spot.postId, spot.fileId).path;

  function useComments(): StoredComments {
    const read = useSpotPosts(spot);
    const mine = useSentPosts(useHost().sender.sent);
    const comments = useMemo(() => (read.data ? spotComments(read.data, path, mine) : undefined), [read.data, mine]);
    return {
      comments,
      loaded: read.isSuccess || read.isError,
      fetching: read.isFetching,
      failed: read.isError && !read.data,
      retry: () => void read.refetch(),
    };
  }

  function useTally(): CommentTally {
    const read = useSpotPosts(spot);
    const comments = useMemo(() => (read.data ? spotComments(read.data, path) : undefined), [read.data]);
    return { comments, failed: read.isError && !read.data };
  }

  function useSending(): StoreSending {
    useWarmComposer();
    const host = useHost();
    const qc = useQueryClient();
    return {
      calls: {
        Composer: SpotComposer,
        // A new spot: the box holds its words until the server has the post.
        create: async ({ anchor }, call) => {
          const root = await sent(host.sender.send({ ...call, spot: { file_id: spot.fileId, anchor } }));
          return spotComment({ root, posts: [root] }, 0, path);
        },
        // A reply shows on its chain at once, under a stand-in the server's post replaces.
        reply: (comment, call) => sent(host.sender.send({ ...call, parentId: comment.comment_id }, (post) => {
          const spotOf = { root_post_id: comment.comment_id, file: null, file_on: null, label: null, quote: null, anchor: null };
          putSpotPost(qc, spot.threadId, { ...post, spot: spotOf }, { fileId: spot.fileId });
          return (saved) => putSpotPost(qc, spot.threadId, saved, { fileId: spot.fileId, drop: post.post_id });
        })),
      },
    };
  }

  /** A reply's words, kept as the chat keeps a comment's, per spot. */
  function useReplyDraft(comment: ArtifactComment): [string, Dispatch<SetStateAction<string>>] {
    const key = draftKeys.spot(spot.threadId, comment.comment_id);
    const [text, setText] = useState(() => readDraft(key)?.text ?? '');
    // Every write goes through `set`, so a send that settles later reads the words as they are then.
    const latest = useRef<string | null>(null);
    const set: Dispatch<SetStateAction<string>> = (next) => {
      const now = typeof next === 'function' ? next(latest.current ?? text) : next;
      latest.current = now;
      setText(now);
      scheduleDraftSave(key, { text: now, mentions: [], commands: [], files: [] });
    };
    return [text, set];
  }

  return {
    key: `post:${spot.postId}:${spot.fileId}`,
    drafts: null,
    pictures: false,
    useComments,
    useTally,
    useSending,
    useReplyDraft,
    writer: WRITER,
    quoteOf: (comment) => (isSpotComment(comment) ? comment.spot_quote : null),
    afterWords: spotFiles,
  };
}

/**
 * The store over a file of the chat's shared workspace. It lists none: the
 * comments there are their owners'. A new one is a message with a copy of
 * the file and the spot on it, which the panel then opens at the pin.
 */
export function workspaceFileStore(threadId: string): CommentStore {
  function useSending(): StoreSending {
    useWarmComposer();
    const host = useHost();
    return {
      calls: {
        Composer: SpotComposer,
        create: async ({ path, anchor }, call) => {
          const saved = await sent(host.sender.send({ ...call, workspaceFile: { path, anchor } }));
          const file = saved.files?.[0];
          if (file) {
            host.openPostFile(saved, file, { spot: saved.post_id });
            return spotComment({ root: saved, posts: [saved] }, 0, spotPlace(saved.post_id, file.file_id).path);
          }
          return spotComment({ root: saved, posts: [saved] }, 0, path);
        },
      },
    };
  }

  return {
    key: `group-file:${threadId}`,
    // Drafts on the same file in the owner's own panel are theirs, not this chat's.
    drafts: `group:${threadId}`,
    pictures: false,
    useComments: () => ({ comments: NONE, loaded: true, fetching: false, failed: false, retry: () => {} }),
    useTally: () => ({ comments: NONE, failed: false }),
    useSending,
    // Nothing listed, so nothing replied to.
    useReplyDraft: () => useState(''),
  };
}
