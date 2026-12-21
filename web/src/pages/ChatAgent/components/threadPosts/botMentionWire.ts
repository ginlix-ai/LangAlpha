/**
 * What a bot's own chat reads of its work in group chats, each read in this
 * one place: the `mention` a member's call arrives as (a report row's
 * source), and the `thread_post` artifact on a `send_message` result that
 * posted into a group chat. Fields are read loosely: a missing one leaves its
 * part of the drawing out, never the drawing.
 */
import type { ReportSource } from '@/types/api';
import type { ThreadPostFile } from '@/types/bots';
import type { MessageProvenance } from '@/types/chat';

export type MentionProvenance = Extract<MessageProvenance, { kind: 'mention' }>;
type MentionSource = Extract<ReportSource, { kind: 'mention' }>;

/** The handle in a group-chat address as the bot names it, `group:<handle>`
 *  or one of its messages, `group:<handle>#<n>`, or null when it is not one. */
export function groupHandle(address: unknown): string | null {
  if (typeof address !== 'string') return null;
  const at = address.indexOf(':');
  if (at < 0 || address.slice(0, at).trim().toLowerCase() !== 'group') return null;
  return address.slice(at + 1).trim().replace(/#\d+$/, '').trim() || null;
}

const str = (value: unknown): string | null => (typeof value === 'string' && value.trim() ? value : null);

/** A post's files as a source lists them; an entry without an id or a name is left out. */
export function readPostFiles(raw: unknown): ThreadPostFile[] {
  if (!Array.isArray(raw)) return [];
  return raw.flatMap((f: unknown) => {
    if (!f || typeof f !== 'object') return [];
    const { file_id: id, name, mime_type: mime, size } = f as Record<string, unknown>;
    const fileId = str(id);
    const fileName = str(name);
    if (!fileId || !fileName) return [];
    return [{ file_id: fileId, name: fileName, mime_type: typeof mime === 'string' ? mime : '', size: typeof size === 'number' ? size : 0 }];
  });
}

/** Who called the bot when not its owner, or null where the source names
 *  nobody by id (the owner's own call). */
function readCaller(raw: unknown): MentionProvenance['caller'] {
  if (!raw || typeof raw !== 'object') return null;
  const { user_id: id, name } = raw as Record<string, unknown>;
  const userId = str(id);
  return userId ? { userId, name: str(name) } : null;
}

/** A mention row's provenance, or null where the source names no thread. */
export function readMentionSource(source: MentionSource): MentionProvenance | null {
  const threadId = str(source.thread_id);
  if (!threadId) return null;
  const caller = readCaller(source.caller);
  return {
    kind: 'mention',
    threadId,
    threadHandle: str(source.thread_handle),
    threadTitle: str(source.thread_title),
    workspaceId: str(source.workspace_id),
    workspaceName: str(source.workspace_name),
    postId: str(source.post_id),
    senderName: str(source.sender_name),
    text: typeof source.text === 'string' ? source.text : null,
    files: readPostFiles(source.files),
    ...(caller ? { caller } : {}),
  };
}

export const THREAD_POST_TYPE = 'thread_post';

/** Where a bot's `send_message` posted, from its result's artifact. */
export interface ThreadPostNote {
  postId: string | null;
  threadId: string;
  threadHandle: string | null;
  threadTitle: string | null;
  workspaceName: string | null;
  /** The files it carried, where the artifact lists them. */
  files: ThreadPostFile[];
}

/** The post a `thread_post` artifact names, or null for any other artifact. */
export function readThreadPostArtifact(artifact: Record<string, unknown> | null | undefined): ThreadPostNote | null {
  if (!artifact || artifact.type !== THREAD_POST_TYPE) return null;
  const threadId = str(artifact.thread_id);
  if (!threadId) return null;
  return {
    postId: str(artifact.post_id),
    threadId,
    threadHandle: str(artifact.thread_handle),
    threadTitle: str(artifact.thread_title),
    workspaceName: str(artifact.workspace_name),
    files: readPostFiles(artifact.files),
  };
}

/** How a group chat is named in a bot's chat: its name, as people know it,
 *  else its handle. */
export function threadLabel(thread: { threadHandle: string | null; threadTitle: string | null }): string | null {
  return thread.threadTitle ?? thread.threadHandle;
}
