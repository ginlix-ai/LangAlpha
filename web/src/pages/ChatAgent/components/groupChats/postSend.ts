/**
 * Sending a post to a group chat, from its box, a message's comments or a
 * comment on a file: one path for the request key, the stand-in, the words
 * for a refusal and where the post lands.
 *
 * A send tried again unchanged after a failure keeps its request key, so the
 * server answers with the first post if it took it; any other send gets a new
 * one. The bots the writer calls that are not in the chat join it with the
 * post (`join_bot`, which seats each of them that needs it), in one request,
 * so a refused post leaves no seat behind.
 *
 * What a post sent from here draws with, the key of its stand-in and this
 * browser's copies of its files, is kept apart from the lists that hold it,
 * for as long as the chat is open: a feed's copy or a read of the page again
 * replaces the post, never its row.
 */
import { useMemo, useState, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient, type QueryClient } from '@tanstack/react-query';
import type { TFunction } from 'i18next';
import { createThreadPost } from '@/api/threadPosts';
import { apiErrorDetailMessage, apiErrorObject } from '@/api/errors';
import { useLocale } from '@/hooks/useLocale';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { ReadyAttachment } from '@/components/ui/chat-input.types';
import { toast } from '@/components/ui/use-toast';
import type { DraftPostQuote } from '@/lib/composerDrafts';
import { formatList } from '@/lib/format';
import { queryKeys } from '@/lib/queryKeys';
import { randomUUID } from '@/lib/randomUUID';
import { noteCall } from '@/lib/threadPostCalls';
import { foldComment, putSpotPost, putThreadPosts, setCommentSummary, standInId } from '@/lib/threadPosts';
import type { ThreadPost, ThreadPostCreate } from '@/types/bots';

export interface PostDraft {
  text: string;
  /** The bots it calls, in the order its words name them; empty for none.
   *  One that `joins` comes into the chat with it. */
  bots: readonly MentionBot[];
  /** A post of the same place it quotes. */
  quote?: DraftPostQuote | null;
  /** Uploads the post takes over, in order. */
  files?: readonly ReadyAttachment[];
  /** The message it comments on; none for a message to the chat. */
  parentId?: string | null;
  /** A place in a file of the chat the message is about. */
  spot?: ThreadPostCreate['spot'];
  /** A place in a workspace file, which the server copies onto the message. */
  workspaceFile?: ThreadPostCreate['workspace_file'];
}

/** `filesGone`: the server no longer holds an upload the send named (used,
 *  expired or not ready), so those files must be uploaded again. `error` is
 *  the refusal, already said to the person. */
export type SendOutcome = { ok: true; post: ThreadPost } | { ok: false; filesGone: boolean; error: unknown };

/** What a post sent from here draws with. */
export interface SentPost {
  post: ThreadPost;
  /** Its row's key: its stand-in's id, which it keeps from the moment it was sent. */
  key: string;
  /** This browser's copies of its files, by file id: nothing to fetch. */
  localFiles?: ReadonlyMap<string, File>;
}

/** Draws a send's stand-in where its place does; the function it hands back
 *  takes the stand-in away, with the saved post to put in its place, or null
 *  for a send that did not go. */
type StandIn = (post: ThreadPost) => (saved: ThreadPost | null) => void;

export interface PostSender {
  send: (draft: PostDraft, standIn?: StandIn) => Promise<SendOutcome>;
  /** The posts sent from here while the chat is open (`useSentPosts`). */
  sent: SentPosts;
}

interface SentPosts {
  subscribe: (changed: () => void) => () => void;
  read: () => ReadonlyMap<string, SentPost>;
}

function sentPosts(): SentPosts & { add: (sent: SentPost) => void } {
  let posts: ReadonlyMap<string, SentPost> = new Map();
  const listeners = new Set<() => void>();
  return {
    subscribe: (changed) => {
      listeners.add(changed);
      return () => listeners.delete(changed);
    },
    read: () => posts,
    add: (sent) => {
      posts = new Map(posts).set(sent.post.post_id, sent);
      for (const changed of listeners) changed();
    },
  };
}

/** The posts sent from here, by id. */
export function useSentPosts(sent: SentPosts): ReadonlyMap<string, SentPost> {
  return useSyncExternalStore(sent.subscribe, sent.read);
}

/** What a send asks of the server, but its request key. Only what it
 *  carries: a plain message sends what it always sent, and a call to one bot
 *  names it as `bot_id`, which a server from before `bot_ids` takes too. */
function askOf({ text, bots, quote, files, parentId, spot, workspaceFile }: PostDraft): ThreadPostCreate {
  return {
    text,
    ...(bots.length === 1 ? { bot_id: bots[0].bot_id } : bots.length > 1 ? { bot_ids: bots.map((b) => b.bot_id) } : {}),
    ...(bots.some((b) => b.joins) ? { join_bot: true } : {}),
    ...(files?.length ? { attachment_ids: files.map((f) => f.attachmentId) } : {}),
    ...(parentId ? { parent_id: parentId } : {}),
    ...(quote ? { quote: quote.whole ? { post_id: quote.post_id } : { post_id: quote.post_id, text: quote.text } } : {}),
    ...(spot ? { spot } : {}),
    ...(workspaceFile ? { workspace_file: workspaceFile } : {}),
  };
}

/** A called bot as the stand-in names it: with its own owner, as the chat's
 *  list gave it, so a teammate's or a workspace's is not drawn as the
 *  writer's. A bot of the writer's that joins with the post is theirs. */
function calledBot(bot: MentionBot, me: { user_id: string; name: string | null }): ThreadPost['to_bots'][number] {
  const yours = bot.yours ?? !bot.ownerId;
  return {
    bot_id: bot.bot_id,
    name: bot.name,
    handle: bot.handle,
    owner: {
      user_id: bot.ownerId ?? me.user_id,
      name: bot.ownerName ?? (yours ? me.name : null),
      ...(bot.kind ? { kind: bot.kind } : {}),
      ...(bot.homeWorkspace ? { home_workspace: bot.homeWorkspace } : {}),
    },
    ...(bot.avatar !== undefined ? { avatar: bot.avatar } : {}),
  };
}

/** A send on its way, drawn at once as the person's, under a local id. */
function standInPost(threadId: string, me: { user_id: string; name: string | null }, draft: PostDraft, requestKey: string): ThreadPost {
  const { bots, text, quote, files, parentId } = draft;
  return {
    post_id: standInId(requestKey),
    thread_id: threadId,
    author: { kind: 'member', user_id: me.user_id, name: me.name },
    text,
    to_bots: bots.map((bot) => calledBot(bot, me)),
    created_at: new Date().toISOString(),
    parent_id: parentId ?? null,
    quote: quote ? { post_id: quote.post_id, author: quote.author, text: quote.text, whole: quote.whole, file_names: quote.file_names ?? [] } : null,
    files: (files ?? []).map((f) => ({ file_id: f.attachmentId, name: f.file.name, mime_type: f.file.type || f.type, size: f.file.size })),
  };
}

/** A saved post lands where it is read at once: its place, its message's
 *  comment line, its file's spots. The feed's copy settles them. */
function land(qc: QueryClient, post: ThreadPost): void {
  const parentId = post.parent_id ?? null;
  putThreadPosts(qc, post.thread_id, [post], parentId);
  if (parentId) setCommentSummary(qc, post.thread_id, parentId, (was) => foldComment(was, post));
  noteCall(qc, post.thread_id, post);
  if (post.spot?.file) putSpotPost(qc, post.thread_id, post, { fileId: post.spot.file.file_id });
}

/** Refusals that say a bot the box offered may not be called by this
 *  person now: another's whose owner stopped letting others call it, or an
 *  organization's or a team's the person is no longer among. */
const NOT_CALLABLE = new Set(['not_your_bot', 'bot_not_for_you']);

/** A refusal said as the chat says it: to whom it did not go, and the server's reason. */
function sayRefused(t: TFunction, locale: string, bots: readonly MentionBot[], error: unknown): void {
  toast({
    variant: 'destructive',
    title: bots.length ? t('bots:threadPost.failed', { name: formatList(bots.map((b) => b.name), locale) }) : t('bots:groupChat.sendFailed'),
    description: apiErrorDetailMessage(error, t) || undefined,
  });
}

const keptFor = (threadId: string) => ({ threadId, sent: sentPosts(), keys: new Map<string, string>() });

/** The chat's one sender, for the life of its screen. */
export function usePostSender({ threadId, workspaceId, me }: {
  threadId: string;
  workspaceId: string;
  me: { user_id: string; name: string | null } | null;
}): PostSender {
  const qc = useQueryClient();
  const { t } = useTranslation();
  const locale = useLocale();
  // Kept for the chat, across the places it sends from.
  const [kept, setKept] = useState(() => keptFor(threadId));
  if (kept.threadId !== threadId) setKept(keptFor(threadId));
  return useMemo(() => ({
    sent: kept.sent,
    send: async (draft, standIn) => {
      const ask = askOf(draft);
      const said = JSON.stringify(ask);
      const requestKey = kept.keys.get(said) ?? randomUUID();
      const shown = standIn && me ? standInPost(threadId, me, draft, requestKey) : null;
      const takeAway = shown ? standIn!(shown) : null;
      let post: ThreadPost;
      try {
        post = await createThreadPost(threadId, { ...ask, request_key: requestKey });
      } catch (error) {
        takeAway?.(null);
        const refusal = apiErrorObject(error)?.type;
        const filesGone = refusal === 'attachment_unavailable';
        // The box offered a bot it may no longer call: its list is read again.
        if (typeof refusal === 'string' && NOT_CALLABLE.has(refusal)) void qc.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.bots(workspaceId) });
        // New uploads make it another send, under a key of its own.
        if (!filesGone) kept.keys.set(said, requestKey);
        sayRefused(t, locale, draft.bots, error);
        return { ok: false, filesGone, error };
      }
      kept.keys.delete(said);
      const localFiles = draft.files?.length ? new Map(draft.files.map((f) => [f.attachmentId, f.file])) : null;
      if (shown || localFiles) kept.sent.add({ post, key: shown?.post_id ?? post.post_id, ...(localFiles ? { localFiles } : {}) });
      land(qc, post);
      takeAway?.(post);
      // Bots the post brought in: where the person's bots are, and the workspace's lists.
      if (draft.bots.some((b) => b.joins)) {
        void qc.invalidateQueries({ queryKey: queryKeys.bots.list() });
        void qc.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.bots(workspaceId) });
      }
      return { ok: true, post };
    },
  }), [kept, qc, t, locale, threadId, workspaceId, me]);
}
