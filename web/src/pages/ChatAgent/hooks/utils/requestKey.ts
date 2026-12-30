/**
 * Idempotency key for a logical send (v4 attempt chain).
 *
 * One UUID per logical send, REUSED when the same send is retransmitted after
 * a failure whose response never arrived: the server dedups on `request_key`
 * (HTTP 409 `duplicate_request`), so a lost-response resubmit adopts the
 * already-accepted run instead of opening a duplicate turn. A send's key is
 * spent with its response's first frame; from then on an identical
 * message is a genuinely new logical send. Only that send's own key is spent:
 * by then the pending key may be another send's.
 *
 * The tracker also follows the file comments each request carries, from the
 * take that opens it to the outcome its exit settles, and tells whoever shows
 * them waiting (`watchComments`). A comment is held by the latest request to
 * carry it, so a retry or a parked send going out takes over from the one
 * that handed it off.
 */

import type { ComposerDraft } from '@/components/ui/chat-input.types';
import type { WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { randomUUID } from '@/lib/randomUUID';
import type { ArtifactCommentsShown, CommentSend } from '@/types/api';
import type { StructuredError } from '@/utils/rateLimitError';
import { commentSendKey } from '../../components/artifactComments/artifactCommentSend';

/** The comments as the send shows them, or only their ids (a resend of a request). */
export type CarriedComments = ArtifactCommentsShown | CommentSend;

/** How a request ended for the comments it carries. */
export type SendOutcome =
  /** The server has the send, or a copy of it under its key. */
  | 'accepted'
  /** Let go with no answer: the comments' rows say where they are. */
  | 'dropped'
  /** A scheduled retry or a parked send carries them on, and settles them in its turn. */
  | 'handedOff'
  /** Refused, or never had: why, as the chat said it. */
  | { refused: string | StructuredError | null; awaitingDelivery?: boolean };

/** A request took the comments, or how the one holding them ended. */
export type CommentSendListener = (comments: CarriedComments, outcome: 'began' | 'returned' | Exclude<SendOutcome, 'handedOff'>) => void;

export function sharedSideIds(draft?: ComposerDraft) {
  return draft?.mentions?.flatMap((m) => m.kind === 'chip' && m.source === 'side-chat' ? [m.sideId] : []);
}

interface TakeOptions {
  sideIds?: string[];
  shareDraft?: ComposerDraft;
  alongside?: boolean;
  key?: string;
  comments?: CarriedComments;
  onAccepted?: (turn: number | undefined, requestKey: string, steered?: boolean) => void;
}

type MissingShares = (keys: string[]) => Promise<ReadonlySet<string>>;

export interface RequestKeyTracker {
  /** Key for this send; reuses the pending key iff the fingerprint matches (a retransmit).
   *  A steer goes out `alongside` others still waiting for their answers, so
   *  it keeps their keys; any other send drops them. `key` is a send going
   *  out again under the key it was sent with. The request holds `comments`
   *  until it settles. */
  take: (fingerprint: string, options?: TakeOptions) => string;
  /** The server has a copy of the send under this key (its first frame came, or a
   *  run delivered or returned it): the same text sent again is a new send. */
  spend: (requestKey: string) => void;
  /** How the request under this key ended for its comments. The first answer
   *  stands; `accepted` also spends the key. */
  settle: (requestKey: string, outcome: SendOutcome, turn?: number, steered?: boolean) => void;
  /** A stop handed back a steer the server had taken, and the comments it carried wait again. */
  returned: (comments: CarriedComments) => void;
  /** A legacy text-only delivery cannot acknowledge a private selection. */
  isSharing: (key: string) => boolean;
  readonly queuedShares: Map<string, ComposerDraft>;
  delivered: (requestKey: string) => void;
  readShare: <T>(sideId: string, signal: AbortSignal, read: () => Promise<T>, missingShares: MissingShares) => Promise<T>;
  pendingShare: (sideId: string, signal: AbortSignal) => Promise<void> | undefined;
  watchComments: (listener: CommentSendListener) => () => void;
}

/** The fingerprint of a plain send or a steer: one text, sent on one thread,
 *  with the cards and file comments it carries, so the same words sent with
 *  another selection or other comments are another send. */
export const sendFingerprint = (
  threadId: string, message: string, comments?: CommentSend | null, draft?: ComposerDraft, cards?: readonly WidgetContextSnapshot[] | null,
): string => {
  // Two private chats can quote identical text. Only reuse a receipt for
  // the same selection, even when both messages look identical on the wire.
  const shares = draft?.mentions?.flatMap((m) => m.kind === 'chip' && m.source === 'side-chat'
    ? [[m.sideId, m.after, m.bookmark, m.branch]] : []);
  const base = shares?.length
    ? `share|${JSON.stringify([threadId, message, shares])}`
    : `send|${threadId}|${message}`;
  const sent = cards?.length ? `${base}|cards:${JSON.stringify(cards.map((c) => [c.widget_id, c.text]))}` : base;
  const key = commentSendKey(comments);
  return key ? `${sent}|comments:${key}` : sent;
};

export const carriedIds = (comments: CarriedComments | null | undefined): string[] => {
  if (!comments) return [];
  return 'ids' in comments ? [...comments.ids] : comments.comments.map((c) => c.comment_id);
};

function onlyThese(comments: CarriedComments, ids: ReadonlySet<string>): CarriedComments {
  return 'ids' in comments
    ? { ...comments, ids: comments.ids.filter((id) => ids.has(id)) }
    : { ...comments, comments: comments.comments.filter((c) => ids.has(c.comment_id)) };
}

export function createRequestKeyTracker(): RequestKeyTracker {
  /** Fingerprint to the key its send went out under, until that send is spent. */
  const pending = new Map<string, string>();
  const receipts = new Map<string, NonNullable<TakeOptions['onAccepted']>>();
  const uncertain = new Set<string>();
  // Add to chat must wait for admission, not the entire streamed reply.
  const queuedShares = new Map<string, ComposerDraft>();
  // Failed rows can still be matched during history replay after Add has
  // reconciled their keys. Keep only the key, never their draft, then.
  const failedShares = new Set<string>();
  let shareRevision = 0;
  const sharing = new Map<string, string[]>();
  const waiters = new Set<() => void>();
  function pendingShare(sideId: string, signal: AbortSignal) {
    const pending = () => [...sharing].some(([key, ids]) => !uncertain.has(key) && ids.includes(sideId));
    if (!pending()) return;
    signal.throwIfAborted();
    return new Promise<void>((resolve, reject) => {
      const check = () => {
        if (!signal.aborted && pending()) return;
        waiters.delete(check);
        signal.removeEventListener('abort', check);
        if (signal.aborted) reject(signal.reason);
        else resolve();
      };
      waiters.add(check);
      signal.addEventListener('abort', check);
    });
  }
  async function readShare<T>(sideId: string, signal: AbortSignal, read: () => Promise<T>, missingShares: MissingShares): Promise<T> {
    // Admission queues its write before releasing the waiter. A whole
    // send can also start and settle while a read waits on the Web Lock.
    for (;;) {
      signal.throwIfAborted();
      const wait = pendingShare(sideId, signal);
      if (wait) {
        await wait;
        continue;
      }
      // Only an unanswered POST needs this check. A queued steer counts as
      // admitted, just as steering_accepted does. Stop can still return it.
      const keys = [...uncertain].filter((key) => sharing.get(key)?.includes(sideId)).slice(0, 100);
      if (keys.length) {
        const revision = shareRevision;
        const missing = await missingShares(keys);
        signal.throwIfAborted();
        if (revision !== shareRevision) continue;
        for (const key of keys) {
          if (uncertain.has(key)) settle(key, missing.has(key) ? 'dropped' : 'accepted', undefined, true);
        }
        continue;
      }
      const before = shareRevision;
      const value = await read();
      if (before === shareRevision) return value;
    }
  }

  function delivered(key: string) {
    settle(key, 'accepted');
    failedShares.delete(key);
    queuedShares.delete(key);
  }

  /** What each request still open carries, and which request holds each comment. */
  const carried = new Map<string, CarriedComments>();
  const holder = new Map<string, string>();
  const listeners = new Set<CommentSendListener>();
  const tell: CommentSendListener = (comments, outcome) => {
    for (const listener of [...listeners]) listener(comments, outcome);
  };

  function keyFor(fingerprint: string, alongside: boolean): string {
    const held = pending.get(fingerprint);
    if (!alongside) {
      for (const [fp, key] of pending) {
        if (fp === fingerprint) continue;
        pending.delete(fp);
        if (!sharing.has(key) && uncertain.delete(key)) receipts.delete(key);
      }
    }
    if (held) return held;
    const key = randomUUID();
    pending.set(fingerprint, key);
    return key;
  }

  function take(
    fingerprint: string,
    { alongside = false, key, comments, onAccepted, sideIds, shareDraft }: TakeOptions = {},
  ): string {
    const requestKey = key ?? keyFor(fingerprint, alongside);
    uncertain.delete(requestKey);
    if (sideIds?.length) {
      shareRevision++;
      sharing.set(requestKey, sideIds);
      // Stop may return a steer before the POST acknowledges it.
      if (shareDraft) queuedShares.set(requestKey, shareDraft);
    }
    if (onAccepted) receipts.set(requestKey, onAccepted);
    const ids = carriedIds(comments);
    if (!comments || ids.length === 0) return requestKey;
    const before = new Set<string>();
    for (const id of ids) {
      const was = holder.get(id);
      if (was && was !== requestKey) before.add(was);
      holder.set(id, requestKey);
    }
    // A request whose comments all went on to this one has nothing left to settle.
    const holding = new Set(holder.values());
    for (const was of before) if (!holding.has(was)) carried.delete(was);
    carried.set(requestKey, comments);
    tell(comments, 'began');
    return requestKey;
  }

  function spend(requestKey: string): void {
    for (const [fingerprint, key] of pending) {
      if (key === requestKey) pending.delete(fingerprint);
    }
  }

  function settle(requestKey: string, outcome: SendOutcome, turn?: number, steered?: boolean): void {
    if (outcome === 'accepted') spend(requestKey);
    if (outcome === 'handedOff') return;
    const receipt = receipts.get(requestKey);
    // A lost steering response returns comments to the queue, but the
    // primary stream can still confirm delivery under this same key.
    if (receipt && typeof outcome === 'object' && outcome.awaitingDelivery) {
      uncertain.add(requestKey);
      if (sharing.has(requestKey)) for (const check of waiters) check();
    } else {
      uncertain.delete(requestKey);
      receipts.delete(requestKey);
      const shared = sharing.delete(requestKey);
      if (shared) {
        queuedShares.delete(requestKey);
        if (outcome !== 'accepted') failedShares.add(requestKey);
      }
      // Acceptance puts back the recovery copy only for a queued steer.
      if (outcome === 'accepted') receipt?.(turn, requestKey, steered);
      if (shared) for (const check of waiters) check();
    }
    const comments = carried.get(requestKey);
    if (!comments) return;
    carried.delete(requestKey);
    const held = new Set(carriedIds(comments).filter((id) => holder.get(id) === requestKey));
    for (const id of held) holder.delete(id);
    if (held.size > 0) tell(onlyThese(comments, held), outcome);
  }

  function watchComments(listener: CommentSendListener): () => void {
    listeners.add(listener);
    return () => listeners.delete(listener);
  }

  const isSharing = (key: string) => sharing.has(key) || queuedShares.has(key) || failedShares.has(key);
  return { take, spend, settle, delivered, isSharing, queuedShares, readShare, pendingShare, returned: (comments) => tell(comments, 'returned'), watchComments };
}
