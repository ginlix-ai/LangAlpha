/**
 * When a turn's run began and settled, as the server saved it. Every tab shows
 * these and so does a reload, whenever each one heard the run end and whatever
 * its own clock says. They come on the run's `run_end`; a view that did not
 * hear the frame (it stopped the run, which closes the stream first, or the
 * stream closed without one) asks for them by the run (`fetchRunTimes`,
 * fetchRunTimes.ts).
 *
 * The browser's clock still counts a run while it goes on, and stands in for
 * the end where the server gives none. A length is only ever taken between two
 * readings of one clock, so a reply whose message takes the server's time keeps
 * the browser's own start in `clockFrom`.
 */
import type { AssistantMessage, ChatMessage, UserMessage } from '@/types/chat';
import type { RunTimes } from '../../utils/api';
import { opensTurn } from '../../components/messageList/messagePredicates';

/** The run, and the bubble it writes to where the run may not have named
 *  itself on one yet. */
export interface RunAt {
  runId: string | null | undefined;
  bubbleId?: string | null;
}

export function readRunTimes({ started, finished, sent }: { started?: unknown; finished?: unknown; sent?: unknown }): RunTimes | null {
  if (typeof started !== 'number' || typeof finished !== 'number') return null;
  return { started, finished, ...(typeof sent === 'number' && { sent }) };
}

export type ReplayedTimes = Pick<AssistantMessage, 'startedAt' | 'completedAt'>;

/** The two times as a replayed turn's message carries them, for the reply that
 *  closes it; null for a turn still running. An older server names no start. */
export function replayedRunTimes(event: { run_started_at?: unknown; run_completed_at?: unknown }): ReplayedTimes | null {
  const at = (iso: unknown) => (typeof iso === 'string' ? Date.parse(iso) : NaN);
  const startedAt = at(event.run_started_at);
  const completedAt = at(event.run_completed_at);
  if (!Number.isFinite(completedAt)) return null;
  return { completedAt, ...(Number.isFinite(startedAt) && { startedAt }) };
}

/** Stamps each replayed turn's times on the reply that closes it, by turn. One
 *  still streaming is the live turn the replay ran alongside: its stream times
 *  it. */
export function stampReplayedTimes<M extends { id?: unknown; role?: unknown; isStreaming?: unknown }>(
  messages: M[], closing: ReadonlyMap<number, string>, times: ReadonlyMap<number, ReplayedTimes>,
): M[] {
  const byId = new Map<unknown, ReplayedTimes>();
  for (const [turn, turnTimes] of times) {
    const id = closing.get(turn);
    if (id) byId.set(id, turnTimes);
  }
  if (byId.size === 0) return messages;
  return messages.map((m) => {
    const own = m.role === 'assistant' && !m.isStreaming ? byId.get(m.id) : undefined;
    return own ? { ...m, ...own } : m;
  });
}

/** The replies the run wrote: those that name it, and the bubble it was
 *  writing to where it ended before it was named there. */
function runReplies(messages: readonly ChatMessage[], { runId, bubbleId }: RunAt): ReadonlySet<AssistantMessage> {
  return new Set(messages.filter((m): m is AssistantMessage => m.role === 'assistant' && !m.unadmitted
    && (m.replayRunId ? m.replayRunId === runId : m.id === bubbleId)));
}

/** The message a reply answers, if the turn has one of its own on screen. */
function openerOf(messages: readonly ChatMessage[], reply: AssistantMessage): UserMessage | undefined {
  for (let i = messages.indexOf(reply) - 1; i >= 0; i--) {
    const m = messages[i];
    if (m.role === 'assistant') return undefined;
    if (m.role !== 'user' || !opensTurn(m)) continue;
    // A row with no turn of its own takes the one the reply after it opens.
    return !m.unadmitted && (m.turnIndex === undefined || m.turnIndex === reply.turnIndex) ? m : undefined;
  }
  return undefined;
}

/** Puts the saved times on the run's replies, all of them, since the one that
 *  closes the turn may not be one that is drawn, and on the message they
 *  answer the time it was saved. */
export function stampRunTimes(messages: ChatMessage[], at: RunAt, { started, finished, sent }: RunTimes): ChatMessage[] {
  const replies = runReplies(messages, at);
  const [first] = replies;
  if (!first) return messages;
  const opener = openerOf(messages, first);
  const clockFrom = first.clockFrom ?? (opener ?? first).timestamp.getTime();
  return messages.map((m) => {
    if (m.role === 'assistant' && replies.has(m)) return { ...m, clockFrom, startedAt: started, completedAt: finished };
    return m === opener && sent !== undefined ? { ...opener, timestamp: new Date(sent) } : m;
  });
}

/** Whether a reply of the run shows an end only this browser saw. */
export function owesRunTimes(messages: readonly ChatMessage[], at: RunAt): boolean {
  return [...runReplies(messages, at)].some((m) => m.completionObservedAt !== undefined && m.completedAt === undefined);
}
