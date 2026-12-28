/**
 * One RAW projection pass over the transcript, producing the turn semantics
 * every consumer needs (edit, regenerate, feedback, the regenerate tail).
 *
 * The projection MUST run over the raw array: a bubble without a stamped turn
 * takes its turn from the positional count of assistant bubbles before it, so
 * hidden bubbles still occupy their turn. Visibility filtering happens
 * afterwards, and only the tail scan (a render affordance) reads the filtered
 * list. Visibility is judged on rendered content, so it lives with that in
 * `contentProjection.ts`: the stream code reads turns from here and must not
 * load the render stack to do it.
 */
import { isContextNotice, isReportRow, isSteeringContinuation, isSteeringUserMessage, opensTurn, type MessageLike } from './messagePredicates';
import type { MessageRecord } from './types';

/** The fields the projection reads, structural for the same reason as `MessageLike`. */
export interface TurnLike extends MessageLike {
  id?: unknown;
  turnIndex?: unknown;
  unadmitted?: unknown;
  hiddenOpener?: unknown;
}

export interface ProjectedMessage<M extends TurnLike = MessageRecord> {
  message: M;
  /** Index into the RAW messages array. */
  rawIndex: number;
  /** Backend turn this bubble belongs to; null for a send the server never
   *  stored, which holds no turn of its own. */
  turnIndex: number | null;
}

function stampedTurn(message: TurnLike): number | null {
  return typeof message.turnIndex === 'number' ? message.turnIndex : null;
}

/**
 * Assign every bubble its backend turn. A bubble stamped with `turnIndex` (the
 * chat view stamps every bubble it creates) keeps it; the rest count, with
 * `c` = the turn the next non-steering assistant bubble opens:
 *
 *   user message              → `c`      (the turn it initiates)
 *   non-steering assistant    → `c`, then `c++`
 *   steering continuation     → `c - 1`  (folds into the turn it continues)
 *
 * A stamp also re-seats the count, so an unstamped bubble after it continues
 * from the stamped turn rather than from zero: a paged transcript opens on
 * turn 75, and counting from its first bubble would address turn 0. Without
 * stamps (the shared view, a subagent's transcript) this is the positional
 * rule both historical derivations agree on: the edit path counted
 * non-steering assistants BEFORE a user message (exclusive) and the
 * feedback/regenerate paths counted up to AND INCLUDING an assistant bubble
 * minus one.
 *
 * A send the server refused before storing it has no turn: the next send
 * takes the number it was given, so giving it one would set two messages on
 * the same turn. It neither takes a turn nor moves the count.
 */
export function projectTurns<M extends TurnLike>(messages: readonly M[]): ProjectedMessage<M>[] {
  const projected = new Array<ProjectedMessage<M>>(messages.length);
  let c = 0;
  for (let i = 0; i < messages.length; i++) {
    const message = messages[i];
    if (message.unadmitted === true) {
      projected[i] = { message, rawIndex: i, turnIndex: null };
      continue;
    }
    const stamp = stampedTurn(message);
    let turnIndex: number;
    if (isSteeringContinuation(message)) {
      turnIndex = stamp ?? c - 1;
    } else if (message.role === 'assistant') {
      turnIndex = stamp ?? c;
      c = turnIndex + 1;
    } else if (stamp !== null && message.role === 'user') {
      // A steering bubble sits inside the turn it steered, so it names its
      // turn without opening one.
      turnIndex = stamp;
      if (!isSteeringUserMessage(message)) c = stamp;
    } else {
      // User bubbles initiate turn `c`; notifications carry no turn of their
      // own and ride the turn they were inserted into.
      turnIndex = c;
    }
    projected[i] = { message, rawIndex: i, turnIndex };
  }
  return projected;
}

/** Whether the bubble belongs to one of the server's turns. */
export function hasTurn<M extends TurnLike>(entry: ProjectedMessage<M>): entry is ProjectedMessage<M> & { turnIndex: number } {
  return entry.turnIndex !== null;
}

/**
 * The turns that opened with no message of their own (a hidden opener), by
 * the flag their replies carry. Such a turn's words rode its send's context,
 * which a regenerate's replay of the turn drops, so none of its bubbles
 * offers one. Read per turn, not per bubble: a steer splits the turn, and the
 * regenerate on its tail would rerun the opener all the same.
 */
export function hiddenOpenerTurns(projected: readonly ProjectedMessage<TurnLike>[]): Set<number> {
  const turns = new Set<number>();
  for (const { message, turnIndex } of projected) {
    if (turnIndex !== null && message.role === 'assistant' && message.hiddenOpener === true) turns.add(turnIndex);
  }
  return turns;
}

/**
 * The newest turn the transcript shows, or null when it shows none. Read from
 * the assistant bubbles alone: a notification rides the count of the turn
 * after it, and a parked message has not opened one yet.
 */
export function newestTurn(messages: readonly TurnLike[]): number | null {
  return newestProjected(projectTurns(messages));
}

function newestProjected(projected: readonly ProjectedMessage<TurnLike>[]): number | null {
  let newest: number | null = null;
  for (const { message, turnIndex } of projected) {
    if (message.role === 'assistant' && turnIndex !== null && (newest === null || turnIndex > newest)) newest = turnIndex;
  }
  return newest;
}

/**
 * The turn the transcript projects for the bubble with this id, or undefined
 * when there is no such bubble or it carries no turn of its own (a
 * notification). A bubble that continues another must read its turn here, not
 * off the bubble: a report-back's bubble has no stamp, only a position.
 */
export function turnOf(messages: readonly TurnLike[], id: string): number | undefined {
  const entry = projectTurns(messages).find((p) => p.message.id === id);
  return entry && entry.message.role !== 'notification' ? entry.turnIndex ?? undefined : undefined;
}

/**
 * Per-bubble "is this the LAST bubble of its backend turn", over the VISIBLE
 * list. A turn can render as several assistant bubbles (a steering
 * continuation, the bubble a reconnect after a dropped stream continues on)
 * but has one regenerate target, so only the turn's last bubble offers the
 * affordance. Read from the projected turn, not the steering flag: a reconnect
 * bubble is no steering continuation and still shares its turn. Computed over
 * the visible list on purpose: a continuation that settled empty is never
 * painted, so it must not steal regenerate from the bubble the user can
 * actually see.
 */
export function computeTurnTails(visible: readonly ProjectedMessage<TurnLike>[]): boolean[] {
  const tail = new Array<boolean>(visible.length).fill(false);
  const endedTurns = new Set<number>();
  for (let i = visible.length - 1; i >= 0; i--) {
    const { message, turnIndex } = visible[i];
    if (message.role !== 'assistant') continue;
    // A reply the server never stored shares a turn with nothing.
    if (turnIndex === null) {
      tail[i] = true;
      continue;
    }
    tail[i] = !endedTurns.has(turnIndex);
    endedTurns.add(turnIndex);
  }
  return tail;
}

/**
 * Per-bubble "does this bubble close a reply", over the VISIBLE list: the
 * turn's tail, or the last bubble before a steer the user sent into the turn.
 * The agent takes a steer in only at its next model call, so what it wrote
 * last before one is what the reader was answering, often a whole answer.
 */
export function computeReplyEnds(visible: readonly ProjectedMessage<TurnLike>[], turnTails: readonly boolean[]): boolean[] {
  const ends = turnTails.slice();
  for (let i = 0; i < visible.length; i++) {
    if (ends[i] || visible[i].message.role !== 'assistant') continue;
    let j = i + 1;
    while (j < visible.length && visible[j].message.role === 'notification') j++;
    const next = visible[j]?.message;
    // A report-back's row is drawn as a steer but nobody wrote it.
    ends[i] = !!next && isSteeringUserMessage(next) && !next.queueError && !isReportRow(next);
  }
  return ends;
}

/**
 * A bubble's time as epoch ms. It arrives as a Date from the chat session and
 * as an ISO string from the market-chat reducer. Reading only the Date dropped
 * the clock for the market transcript, and a turn with no start gets no fold
 * at all, so the whole panel silently kept the pre-fold layout.
 */
export function messageTimeMs(value: unknown): number | undefined {
  const ms = value instanceof Date ? value.getTime()
    : typeof value === 'number' ? value
      : typeof value === 'string' ? Date.parse(value)
        : NaN;
  return Number.isFinite(ms) ? ms : undefined;
}

type Timed = TurnLike & {
  replayRunId?: string;
  timestamp?: unknown; startedAt?: number; clockFrom?: number; completedAt?: number; completionObservedAt?: number;
};

export interface TurnTimes {
  startedAt?: number;
  endedAt?: number;
}

/**
 * When each turn began and ended, epoch ms, both ends always by one clock and
 * of one run.
 *
 * A turn the server timed reads the newest reply that says so: its run's own
 * start and end. An earlier reply can be of a run that failed before a retry,
 * and its end is no end of the retry's.
 * An older server names no start, and the turn then begins at its message.
 *
 * Any other turn, one of `running` or one whose end only this browser saw, is
 * on this browser's clock, which can be minutes from the server's: from where
 * its newest reply says its run began (`clockFrom`), else from its message.
 *
 * The message is the one that opened the turn, the later of two on one count;
 * a steer rides a turn it did not open, and its replayed time is not history
 * time. A turn with no row of its own (a report-back whose row names no
 * source, or one attached live) begins at its first reply, the nearest thing.
 */
export function turnTimes(entries: readonly ProjectedMessage<Timed>[], running: ReadonlySet<number>): Map<number, TurnTimes> {
  const turns = new Map<number, { opened?: number; runId?: string; clockFrom?: number; end?: Timed }>();
  for (const { message, turnIndex } of entries) {
    if (turnIndex === null) continue;
    const at = messageTimeMs(message.timestamp);
    if (message.role === 'user') {
      if (opensTurn(message)) turns.set(turnIndex, { opened: at });
    } else if (message.role === 'assistant') {
      let turn = turns.get(turnIndex) ?? {};
      if (message.replayRunId && turn.runId && message.replayRunId !== turn.runId) turn = { opened: turn.opened };
      turns.set(turnIndex, {
        opened: turn.opened ?? at,
        runId: message.replayRunId ?? turn.runId,
        clockFrom: message.clockFrom ?? turn.clockFrom,
        end: message.completedAt !== undefined || message.completionObservedAt !== undefined ? message : turn.end,
      });
    }
  }
  return new Map([...turns].map(([turnIndex, { opened, clockFrom, end }]) => {
    const timed = end?.completedAt !== undefined && !running.has(turnIndex);
    return [turnIndex, timed
      ? { startedAt: end.startedAt ?? opened, endedAt: end.completedAt }
      : { startedAt: clockFrom ?? opened, endedAt: end?.completionObservedAt }];
  }));
}

/** When the newest turn started on this browser's clock, by
 *  {@link turnTimes}; undefined with no turn. */
export function newestTurnStart(messages: readonly Timed[]): number | undefined {
  const projected = projectTurns(messages);
  const newest = newestProjected(projected);
  return newest === null ? undefined : turnTimes(projected, new Set([newest])).get(newest)?.startedAt;
}

/**
 * The turns still working, which the fold rows and the quiet fold both read.
 * The newest turn while the session streams: a bubble's own `isStreaming` is
 * per model call, and the session's `isLoading` spans the whole turn, tool
 * execution included. And any turn with a bubble streaming. Read from the raw
 * projection, as the newest turn is: between two model calls a running
 * turn may paint no bubble at all.
 */
export function liveTurns<M extends TurnLike & { isStreaming?: unknown }>(
  projected: readonly ProjectedMessage<M>[],
  newest: number | null,
  isLoading: boolean,
): Set<number> {
  const live = new Set<number>();
  if (isLoading && newest !== null) live.add(newest);
  for (const { message, turnIndex } of projected) {
    if (message.role !== 'assistant' || turnIndex === null || live.has(turnIndex)) continue;
    if (message.isStreaming) live.add(turnIndex);
  }
  return live;
}

/** Where a turn sits in a list, by index: the message that opened it and
 *  its replies. */
export interface TurnSpan {
  opener: number | null;
  replies: number[];
}

/**
 * Each turn's span in `entries`. A steer is projected onto the turn it lands
 * in and opens none; of two openers on one count the later is the turn's, and
 * its replies start over there, as its clock does (`turnTimes`).
 */
export function turnSpans<M extends TurnLike>(entries: readonly ProjectedMessage<M>[]): Map<number, TurnSpan> {
  const spans = new Map<number, TurnSpan>();
  for (let i = 0; i < entries.length; i++) {
    const { message, turnIndex } = entries[i];
    if (turnIndex === null) continue;
    if (message.role === 'user') {
      if (opensTurn(message)) spans.set(turnIndex, { opener: i, replies: [] });
    } else if (message.role === 'assistant') {
      const span = spans.get(turnIndex);
      if (span) span.replies.push(i);
      else spans.set(turnIndex, { opener: null, replies: [i] });
    }
  }
  return spans;
}

/**
 * Whether the newest turn has a reply that has done nothing yet: nothing in
 * it but context notices (`isContextNotice`), no call being written. Scans
 * back from the end only, since the view asks on every streamed chunk.
 */
export function newestTurnUnstarted(messages: readonly (MessageLike & {
  contentSegments?: readonly { type?: unknown; context?: unknown }[];
  pendingToolCallChunks?: object;
  queued?: unknown;
})[]): boolean {
  let replies = 0;
  for (let i = messages.length - 1; i >= 0; i--) {
    const message = messages[i];
    if (message.role === 'assistant') {
      if (!(message.contentSegments ?? []).every(isContextNotice)) return false;
      if (Object.keys(message.pendingToolCallChunks ?? {}).length > 0) return false;
      replies++;
    } else if (message.role === 'user' && !message.queued && opensTurn(message)) {
      // A send parked behind the compaction is not the turn it holds.
      return replies > 0;
    }
  }
  return false;
}
