/**
 * Search across everything the user said and was told: thread titles, the
 * turns of every thread (their message and the agent's final answer), and the
 * files in their workspaces' folders, served by `GET /api/v1/search`. The command palette is its one reader.
 *
 * The wire types live here and nowhere else, so a field the server renames is
 * one edit.
 */
import { api } from '@/api/client';
import type { ThreadBotRole } from '@/types/api';

/** `[start, end)` offsets into the string they arrive with. */
export type MatchRange = [number, number];

export type SearchKind = 'threads' | 'turns' | 'files';

export interface SearchThreadHit {
  thread_id: string;
  /** The title, or the first message when the thread has none. */
  title: string;
  workspace_id: string;
  workspace_name: string;
  /** Set on a thread an automation runs in. */
  automation_name: string | null;
  updated_at: string;
  /** Pinned to the top of its workspace. */
  is_pinned: boolean;
  /** The thread has a title of its own; `title` is otherwise its first message. */
  has_title: boolean;
  /** Spans of `title` the query matched. */
  match: MatchRange[];
  /** The thread's handle, where the server sends it. */
  handle?: string | null;
  /** The thread is archived: found after every live one. */
  archived?: boolean;
  /** The bot the thread belongs to, as the thread lists say it; absent from an older server. */
  bot_id?: string | null;
  bot_role?: ThreadBotRole | null;
}

/** Someone other than the reader, a group chat's bot among them. */
export interface SearchAuthor {
  /** None for a person with no name. */
  name: string | null;
}

export interface SearchTurnHit {
  thread_id: string;
  thread_title: string;
  workspace_id: string;
  workspace_name: string;
  turn_index: number;
  /** Whose words matched: the user's message, or the agent's answer. */
  side: 'user' | 'agent';
  /** About 160 characters around the first match. */
  snippet: string;
  /** Spans of `snippet` the query matched. */
  matches: MatchRange[];
  turn_at: string;
  /** Whether the turn's thread is pinned to the top of its workspace. */
  is_pinned: boolean;
  /** The turn's thread has a title of its own; `thread_title` is otherwise its first message. */
  has_title: boolean;
  archived?: boolean;
  /** What was found: a turn of the conversation, what a subagent reported back, or a group chat's message. */
  source?: 'turn' | 'task' | 'post';
  /** The message that says it, when it was sent while the turn was running: its bubble's request key. */
  message_id?: string | null;
  /** A `task` hit's subagent, whose transcript it opens, and what it was asked to do. */
  task_id?: string | null;
  task_name?: string | null;
  /** A `post` hit's message, and the comment under it the words are in, if one. */
  post_id?: string | null;
  comment_id?: string | null;
  /** Who sent the message, or wrote the post, when it was not the reader. */
  author?: SearchAuthor | null;
  /** The thread whose panel holds this one, for a side chat. */
  side_chat_of?: string | null;
  /** The turn's thread's bot, as on a thread hit. */
  bot_id?: string | null;
  bot_role?: ThreadBotRole | null;
}

export interface SearchFileHit {
  workspace_id: string;
  workspace_name: string;
  /** Relative to the workspace's folder. */
  path: string;
  name: string;
  size: number | null;
  modified_at: string | null;
  /** Spans of `path` the query matched, in UTF-16 units. */
  match: MatchRange[];
}

export interface SearchResponse {
  threads: SearchThreadHit[];
  turns: SearchTurnHit[];
  /** Files whose name matched first. None in a thread's scope. */
  files: SearchFileHit[];
  /** Where each kind's next page starts; null once it has no more. */
  next_cursor: Record<SearchKind, string | null>;
  /** Kinds whose search ran out of time; the others still answered. */
  failed: SearchKind[];
  /** The query searched in place of the one asked, which found nothing: a word of it misspelled. It is the one a cursor pages. */
  corrected?: string | null;
}

/** The longest query the server takes. */
export const MAX_SEARCH_CHARS = 200;

export interface SearchParams {
  /** At most `MAX_SEARCH_CHARS`. */
  q: string;
  /** Per kind; the server allows up to 50. */
  limit?: number;
  /** Every kind when unset. A cursor pages its own kind alone. */
  kinds?: SearchKind | readonly SearchKind[];
  cursor?: string | null;
  /** Only this workspace's threads, turns and files. */
  workspaceId?: string;
  /** Only this thread's turns, with no cap per thread; the threads come back empty. */
  threadId?: string;
  /** False leaves out what subagents reported. */
  tasks?: boolean;
  /** ISO times: from `since`, up to and not including `until`. */
  since?: string;
  until?: string;
}

/** What the preview pane asks for: a turn (the newest with none named), a subagent's report or a group chat's message. */
export interface SearchPreviewTarget {
  threadId: string;
  turnIndex: number | null;
  /** One sent while the turn was running, in place of its own message. */
  messageId?: string | null;
  taskId?: string | null;
  /** A message, or a comment under one. */
  postId?: string | null;
  /** The words searched for: each side comes cut around where it says them. */
  q?: string;
}

export interface SearchPreview {
  thread_id: string;
  title: string;
  workspace_id: string;
  workspace_name: string;
  turn_index: number;
  turn_at: string;
  /** Each side clipped to about 4000 characters, around the words asked for. */
  user_text: string;
  answer_text: string;
  source?: 'turn' | 'task' | 'post';
  /** As on its hit. */
  author?: SearchAuthor | null;
}

export async function searchConversations(
  { q, limit, kinds, cursor, workspaceId, threadId, tasks, since, until }: SearchParams,
  { signal }: { signal?: AbortSignal } = {},
): Promise<SearchResponse> {
  const { data } = await api.get<Partial<SearchResponse>>('/api/v1/search', {
    params: { q, limit, kinds: typeof kinds === 'string' ? kinds : kinds?.join(','), cursor: cursor ?? undefined, workspace_id: workspaceId, thread_id: threadId, tasks, since, until },
    signal,
  });
  // A kind not asked for (or a server that predates it) comes back absent.
  return {
    threads: data.threads ?? [],
    turns: data.turns ?? [],
    files: data.files ?? [],
    next_cursor: { threads: null, turns: null, files: null, ...data.next_cursor },
    failed: data.failed ?? [],
    corrected: data.corrected ?? null,
  };
}

/** What a row stands for, as text; 404 until it is indexed. */
export async function getSearchPreview(
  { threadId, turnIndex, messageId, taskId, postId, q }: SearchPreviewTarget,
  { signal }: { signal?: AbortSignal } = {},
): Promise<SearchPreview> {
  const { data } = await api.get<SearchPreview>('/api/v1/search/preview', {
    params: { thread_id: threadId, turn_index: turnIndex ?? undefined, message_id: messageId ?? undefined, task_id: taskId ?? undefined, post_id: postId ?? undefined, q: q || undefined },
    signal,
  });
  return data;
}
