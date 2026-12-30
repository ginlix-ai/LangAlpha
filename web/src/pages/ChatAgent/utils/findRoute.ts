/**
 * Where a search found something, as an address: `?find=` the words, and
 * `turn` the turn they are in (`in=agent` when its answer held them, `msg` the
 * message that did when it was sent while the turn ran), so a refresh, a new tab, a copied link and Back all come to the same place. A
 * thread shows them in its find bar (useThreadFind); a subagent's transcript,
 * a side chat (`side`) and a group chat's message (`post`, and `comment` for
 * one under it) mark them.
 */
import { threadPath } from './chatRoutes';

export interface FindPlace {
  words: string;
  turn: number | null;
  side: 'user' | 'agent';
  /** The message sent while the turn was running that says them, by its request key. */
  message?: string | null;
}

export interface Found {
  threadId: string;
  words: string;
  turn?: number;
  side?: 'user' | 'agent';
  message?: string | null;
  taskId?: string | null;
  postId?: string | null;
  /** The comment under `postId` that said it. */
  commentId?: string | null;
  /** The thread whose panel holds `threadId`, a side chat: its find is in that panel. */
  sideChatOf?: string | null;
}

/** A bar with nothing found: opened on no words, or on ones nothing says. */
export const findOf = (words: string): FindPlace => ({ words, turn: null, side: 'user' });

const PARAMS = ['find', 'turn', 'in', 'msg', 'post', 'comment', 'side'] as const;

export function foundPath({ threadId, words, turn, side, message, taskId, postId, commentId, sideChatOf }: Found): string {
  const params = new URLSearchParams();
  params.set('find', words);
  if (sideChatOf) params.set('side', threadId);
  if (postId) {
    params.set('post', postId);
    if (commentId) params.set('comment', commentId);
  } else if ((!taskId || sideChatOf) && turn !== undefined) {
    // The panel draws a side chat and none of its tasks, so what one reported
    // opens at the turn that launched it.
    params.set('turn', String(turn));
    if (side === 'agent') params.set('in', side);
    if (message) params.set('msg', message);
  }
  return `${sideChatOf ? threadPath(sideChatOf) : threadPath(threadId, taskId ?? undefined)}?${params}`;
}

function placeIn(params: URLSearchParams): FindPlace | null {
  const words = params.get('find');
  if (words === null) return null;
  const turn = params.get('turn');
  const message = params.get('msg');
  return {
    words,
    turn: turn && /^\d{1,9}$/.test(turn) ? Number(turn) : null,
    side: params.get('in') === 'agent' ? 'agent' : 'user',
    ...(message ? { message } : {}),
  };
}

/** The find the thread's own transcript is asked for, or null for none; empty words are a bar just opened. */
export function readFind(search: string): FindPlace | null {
  const params = new URLSearchParams(search);
  return params.has('side') || params.has('post') ? null : placeIn(params);
}

/** The side chat an address opens beside its thread, and the find in it. */
export function readSideFind(search: string): (FindPlace & { threadId: string }) | null {
  const params = new URLSearchParams(search);
  const threadId = params.get('side');
  const place = placeIn(params);
  return threadId && place ? { ...place, threadId } : null;
}

/** The group chat message an address names, or a comment under it, and the words found there. */
export function readPostFind(search: string): { postId: string; commentId: string | null; words: string } | null {
  const params = new URLSearchParams(search);
  const postId = params.get('post');
  return postId ? { postId, commentId: params.get('comment'), words: params.get('find') ?? '' } : null;
}

/** `search` with this find in place of its own, or with none, everything else it carries kept. */
export function withFind(search: string, find: FindPlace | null): string {
  const params = new URLSearchParams(search);
  for (const name of PARAMS) params.delete(name);
  if (find) {
    params.set('find', find.words);
    if (find.turn !== null) params.set('turn', String(find.turn));
    if (find.turn !== null && find.side === 'agent') params.set('in', 'agent');
    if (find.turn !== null && find.message) params.set('msg', find.message);
  }
  const next = params.toString();
  return next ? `?${next}` : '';
}
