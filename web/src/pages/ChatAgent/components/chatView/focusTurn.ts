/**
 * A jump to one turn of a thread (what a search found, a linked thread's
 * `LocationState.focusTurn`), or to the original a bot's message quotes: what
 * the view does next to get there, from the transcript it holds and what the
 * top of it can do.
 */
import type { ConversationQuote } from '@/types/chat';
import type { OlderHistoryStatus } from '../../session/history/historyWindow';
import type { AnchorPart } from '../../utils/scrollDom';
import { quotedOriginal, type QuotableMessage } from '../messageList/conversationMessage';
import { isSteeringUserMessage, opensTurn, reportOf } from '../messageList/messagePredicates';

/**
 * `reveal` the bubble named (`part` of it for a bot's message); `load` the
 * next older page toward the target (a far one takes several); `wait` while
 * a page or a reload is on its way, or a fork holds the top; `failed` when
 * the last page did not arrive, which the jump asks for once more; `missing`
 * when the thread does not have the target (a fork cut it, the index is past
 * the newest turn, or a quote's original is gone).
 */
export type FocusTurnStep =
  | { kind: 'latest' }
  | { kind: 'reveal'; id: string; part?: AnchorPart }
  | { kind: 'load' }
  | { kind: 'wait' }
  | { kind: 'failed' }
  | { kind: 'missing' };

type FocusMessage = QuotableMessage & { provenance?: unknown; replayRunId?: unknown };

/** Where a jump goes: a turn's opening, the newest message, or a quote's original. */
export type FocusTarget = number | 'latest' | ConversationQuote;

/** The turn to page toward, or null when the jump names no turn. */
export function targetTurn(target: FocusTarget): number | null {
  if (target === 'latest') return null;
  return typeof target === 'number' ? target : target.turn_index;
}

const turnOf = (m: FocusMessage): number | null => (typeof m.turnIndex === 'number' ? m.turnIndex : null);

/**
 * The bubble turn `turn` opens with: its opening message, or, for a turn
 * that opens with nothing drawn as a bubble (a wakeup's row, a hidden
 * opener), the first bubble it drew. A notification draws no bubble a jump
 * can land on.
 */
export function turnOpenerId(messages: readonly FocusMessage[], turn: number): string | null {
  let first: string | null = null;
  for (const m of messages) {
    if (turnOf(m) !== turn || typeof m.id !== 'string' || m.role === 'notification') continue;
    if (opensTurn(m)) return m.id;
    first ??= m.id;
  }
  return first;
}

/** The bubbles turn `turn` may draw, its opener first: a turn whose opener
 *  is folded away or never drawn is landed on at the next one that is. With
 *  a `side`, that speaker's alone. */
export function turnBubbleIds(messages: readonly FocusMessage[], turn: number, side?: 'user' | 'agent'): string[] {
  const opener = turnOpenerId(messages, turn);
  const ids: string[] = [];
  for (const m of messages) {
    if (turnOf(m) !== turn || typeof m.id !== 'string' || m.role === 'notification') continue;
    if (side && (m.role === 'user') !== (side === 'user')) continue;
    if (m.id === opener) ids.unshift(m.id);
    else ids.push(m.id);
  }
  return ids;
}

/**
 * What a search names a message sent while its turn was running by: its
 * request key, or, for one sent with none (from a chat app), its place among
 * those of the turn, counted as the server counts it (`_sent_during`,
 * committed.py). Null for any other message.
 */
export function sentDuring(messages: readonly FocusMessage[], id: unknown): string | null {
  const at = messages.findIndex((m) => m.id === id);
  const m = messages[at];
  if (!m || !isSteeringUserMessage(m) || reportOf(m)) return null;
  if (typeof m.requestKey === 'string') return m.requestKey;
  const keyless = messages.slice(0, at + 1).filter((one) =>
    turnOf(one) === turnOf(m) && isSteeringUserMessage(one) && !reportOf(one) && typeof one.requestKey !== 'string');
  return String(keyless.length);
}

/** A quote's original is found as `quotedOriginal` reads it; the turn's
 *  opener is never a stand-in for one gone. */
export function focusTurnStep(
  messages: readonly FocusMessage[],
  target: FocusTarget,
  status: OlderHistoryStatus,
  runId?: string,
): FocusTurnStep {
  if (target === 'latest') return { kind: 'latest' };
  const found = typeof target === 'number' ? turnOpenerId(messages, target) : quotedOriginal(messages, target);
  if (typeof found === 'string') {
    // An edit can reuse a turn number. An older replay without a run ID
    // cannot confirm that the opener is the request named by the link.
    if (runId && messages.find((m) => m.id === found)?.replayRunId !== runId) return { kind: 'latest' };
    return { kind: 'reveal', id: found };
  }
  if (found) return { kind: 'reveal', ...found };
  const turn = targetTurn(target);
  if (turn === null) return { kind: 'missing' };
  // The transcript runs from its oldest loaded turn to the newest, so a turn
  // at or after the oldest one loaded and not in it is not in the thread.
  let oldest: number | null = null;
  for (const m of messages) {
    const t = turnOf(m);
    if (t !== null && (oldest === null || t < oldest)) oldest = t;
  }
  if (oldest !== null && oldest <= turn) return { kind: 'missing' };
  switch (status) {
    case 'idle':
      return { kind: 'load' };
    case 'loading':
    case 'reloading':
    case 'held':
      return { kind: 'wait' };
    case 'failed':
      return { kind: 'failed' };
    case 'end':
      // The start of the thread.
      return { kind: 'missing' };
  }
}
