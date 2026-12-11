/**
 * The quiet checks' fold: wake turns with nothing to read are drawn as one row
 * per run of them, in place of the turns. A turn has nothing to read when it
 * ended quietly and changed no wakeup, or when a plan's limit stopped it
 * before it did anything: a woken automation keeps waking while the limit
 * holds, and each of those turns says only that. A run is back-to-back turns
 * that ended the same way. A turn still running shows as any turn does until
 * it ends, and then joins the run above it. A quiet turn that changed a
 * wakeup stays a turn, closed by its quiet line. Read from each turn's own
 * bubbles, the same live and on replay.
 */
import type { WakeupArrival } from '@/types/chat';
import type { WakeNotice } from '@/types/wakeups';
import { planStopOf } from '@/lib/upstreamFailure';
import type { StructuredError } from '@/utils/rateLimitError';
import { quietTurnEnd, type QuietEnd } from '../../session/wakeupEvents';
import { messageTimeMs, type ProjectedMessage } from './turnProjection';
import type { MessageRecord } from './types';

/** How a folded wake turn ended: quietly, with the agent's one line on what
 *  it checked, or at a plan's limit before it did anything. */
export type CheckEnd = { kind: 'quiet'; status: string } | { kind: 'stopped' };

/** One wake turn with nothing to read, as its fold lists it. */
export interface QuietCheck {
  turnIndex: number;
  /** Epoch ms the turn started, when known. */
  startedAt?: number;
  notices: WakeNotice[];
  end: CheckEnd;
}

/** What the list draws, in order: an entry of the visible list, by its
 *  index there, or the fold standing for a run of checks that ended alike.
 *  A stopped run that ends the thread is followed by its newest check's
 *  reply, as an entry: the stop's card, with what the turn can do instead,
 *  is that reply's own. Once a later turn follows, the stop has nothing left
 *  to offer, and its card would read as a limit still in the way of a thread
 *  that has moved on, so the fold alone stands for it. Whether one follows is
 *  `newestTurn`, read from the raw projection: a running turn whose bubble
 *  so far holds only hidden tools is not in the visible list. */
export type QuietPlanItem =
  | { kind: 'entry'; index: number }
  | { kind: 'quiet'; checks: QuietCheck[] };

function arrivalOf(message: MessageRecord): WakeupArrival | undefined {
  return (message.role as string) === 'notification' ? message.wakeup as WakeupArrival | undefined : undefined;
}

/**
 * The rows a wake turn spans from its opener at `start`: its replies, and
 * the rows of the notices it took in while running, through the last of
 * those after its last reply. Null when a row of any other kind sits among
 * its replies (a steer, a task's report, a divider): folding the turn would
 * hide that row, and folding around it would leave the turn half shown.
 */
function quietSpan(
  visible: readonly ProjectedMessage[],
  start: number,
  turn: number,
): { end: number; reply: number; notices: WakeNotice[] } | null {
  let last = start;
  for (let k = start + 1; k < visible.length; k++) {
    const { message, turnIndex } = visible[k];
    if ((message.role as string) !== 'assistant') continue;
    if (turnIndex !== turn) break;
    last = k;
  }
  const notices: WakeNotice[] = [];
  for (let k = start + 1; k <= last; k++) {
    const { message, turnIndex } = visible[k];
    if ((message.role as string) === 'assistant' && turnIndex === turn) continue;
    const arrival = arrivalOf(message);
    if (arrival?.source !== 'delivered') return null;
    notices.push(...arrival.notices);
  }
  let end = last + 1;
  for (; end < visible.length; end++) {
    const arrival = arrivalOf(visible[end].message);
    if (arrival?.source !== 'delivered') break;
    notices.push(...arrival.notices);
  }
  return { end, reply: last, notices };
}

/**
 * One turn's quiet end, kept per bubble list so it keeps one identity while
 * the list recomputes on every streamed frame. Keyed on the turn's last
 * bubble, whose record is replaced whenever it changes; the others are
 * compared too, since an earlier one can be replaced alone.
 */
const cache = new WeakMap<MessageRecord, { bubbles: MessageRecord[]; end: QuietEnd | null }>();

function cachedQuietEnd(bubbles: MessageRecord[]): QuietEnd | null {
  const tail = bubbles[bubbles.length - 1];
  const hit = cache.get(tail);
  if (hit && hit.bubbles.length === bubbles.length && hit.bubbles.every((b, k) => b === bubbles[k])) return hit.end;
  const end = quietTurnEnd(bubbles);
  cache.set(tail, { bubbles, end });
  return end;
}

/**
 * How each settled turn ended quietly, by turn. `turned` is the raw
 * projection, whose bubbles a turn's calls are read from, hidden ones
 * included; `live` the turns still working, which have not ended yet.
 */
export function quietEndsByTurn(turned: readonly ProjectedMessage[], live: ReadonlySet<number>): Map<number, QuietEnd> {
  const bubbles = new Map<number, MessageRecord[]>();
  for (const { message, turnIndex } of turned) {
    if ((message.role as string) !== 'assistant' || turnIndex === null || live.has(turnIndex)) continue;
    const list = bubbles.get(turnIndex);
    if (list) list.push(message);
    else bubbles.set(turnIndex, [message]);
  }
  const ends = new Map<number, QuietEnd>();
  for (const [turn, list] of bubbles) {
    const end = cachedQuietEnd(list);
    if (end) ends.set(turn, end);
  }
  return ends;
}

/**
 * The settled turns a plan's limit stopped before they did anything. A turn
 * with a bubble that draws anything but its failure keeps its bubbles, since
 * folding them would hide that work. `bare` is the bubble's own reading of
 * that (`isBareAssistantMessage`), so the two never disagree.
 */
export function planStoppedTurns(
  turned: readonly ProjectedMessage[],
  live: ReadonlySet<number>,
  bare: (message: MessageRecord) => boolean,
): Set<number> {
  const stopped = new Set<number>();
  const worked = new Set<number>();
  for (const { message, turnIndex } of turned) {
    if ((message.role as string) !== 'assistant' || turnIndex === null || live.has(turnIndex)) continue;
    if (!bare(message)) worked.add(turnIndex);
    const failure = message.error ? message.structuredError as StructuredError | undefined : undefined;
    if (failure && planStopOf(failure)) stopped.add(turnIndex);
  }
  for (const turn of worked) stopped.delete(turn);
  return stopped;
}

/** The list's entries with each run of back-to-back wake turns that have
 *  nothing to read, and ended alike, drawn as one fold. */
export function planQuietChecks(
  visible: readonly ProjectedMessage[],
  quietEnds: ReadonlyMap<number, QuietEnd>,
  planStopped: ReadonlySet<number>,
  newestTurn: number,
): QuietPlanItem[] {
  const endOf = (turn: number): CheckEnd | null => {
    const quiet = quietEnds.get(turn);
    if (quiet && !quiet.changed) return { kind: 'quiet', status: quiet.status };
    return planStopped.has(turn) ? { kind: 'stopped' } : null;
  };
  const items: QuietPlanItem[] = [];
  let run: QuietCheck[] | null = null;
  // The reply a stopped run hands back to the list, once the run ends.
  let tail: number | null = null;
  const endRun = () => {
    if (tail !== null) items.push({ kind: 'entry', index: tail });
    run = null;
    tail = null;
  };
  for (let i = 0; i < visible.length; i++) {
    const { message } = visible[i];
    const arrival = arrivalOf(message);
    const turn = arrival?.source === 'wake' ? arrival.turnIndex : undefined;
    const end = turn === undefined ? null : endOf(turn);
    const span = end && turn !== undefined ? quietSpan(visible, i, turn) : null;
    if (!arrival || turn === undefined || !end || !span) {
      endRun();
      items.push({ kind: 'entry', index: i });
      continue;
    }
    const check: QuietCheck = {
      turnIndex: turn,
      startedAt: messageTimeMs(message.timestamp),
      notices: [...arrival.notices, ...span.notices],
      end,
    };
    if (run && run[0].end.kind === end.kind) {
      run.push(check);
    } else {
      endRun();
      run = [check];
      items.push({ kind: 'quiet', checks: run });
    }
    if (end.kind === 'stopped') tail = turn === newestTurn ? span.reply : null;
    i = span.end - 1;
  }
  endRun();
  return items;
}
