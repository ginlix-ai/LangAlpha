/**
 * Where a Home turn ran, when it was the user's cloud computer standing in
 * for the machine Home lives on. The live stream says so with a
 * `turn_placement` frame and a replay with the turn's query metadata; both
 * put it on the turn's opening row, which draws it under the message.
 */
import type { HomeFallback } from '@/types/sse';
import { isSteeringContinuation, opensTurn } from '../../components/messageList/messagePredicates';
import { projectTurns } from '../../components/messageList/turnProjection';
import type { MessageRecord } from '../../hooks/utils/types';

/** The server's value, or null for anything that is not one. */
export function readHomeFallback(value: unknown): HomeFallback | null {
  if (!value || typeof value !== 'object') return null;
  const { computer_id, computer_name, cloud_computer_id, cloud_name, at, reason } = value as Record<string, unknown>;
  if (
    typeof computer_id !== 'string'
    || typeof computer_name !== 'string'
    || typeof cloud_computer_id !== 'string'
    || typeof cloud_name !== 'string'
    || !cloud_name
    || typeof at !== 'string'
    || (reason !== 'unreachable' && reason !== 'command')
  ) {
    return null;
  }
  return { computer_id, computer_name, cloud_computer_id, cloud_name, at, reason };
}

/**
 * The rows with `fallback` on the user row that opened the turn: the last one
 * above its reply, past any steers, or above everything while the reply is
 * not drawn yet. Null takes it off, but only from a row of the reply's own
 * turn: every Home turn on Home's own computer sends one, and a run with no
 * row of its own (a resume) would otherwise clear the turn above it. The turn
 * is the transcript's, so a retry that keeps an earlier bubble of its turn
 * still clears its row. The same rows when there is nothing to change.
 */
export function stampHomeFallback(
  prev: MessageRecord[],
  assistantMessageId: string,
  fallback: HomeFallback | null,
): MessageRecord[] {
  const at = prev.findIndex((m) => m.id === assistantMessageId);
  const end = at === -1 ? prev.length : at;
  const turns = fallback === null && at !== -1 ? projectTurns(prev) : null;
  let pastAReply = false;
  for (let i = end - 1; i >= 0; i -= 1) {
    const row = prev[i];
    if (row.role === 'assistant' && !isSteeringContinuation(row)) {
      pastAReply = true;
      continue;
    }
    if (!opensTurn(row)) continue;
    const ownTurn = turns ? turns[i].turnIndex === turns[at].turnIndex : !pastAReply;
    if (fallback === null && (!ownTurn || row.homeFallback === undefined)) return prev;
    const next = prev.slice();
    next[i] = { ...row, homeFallback: fallback ?? undefined };
    return next;
  }
  return prev;
}
