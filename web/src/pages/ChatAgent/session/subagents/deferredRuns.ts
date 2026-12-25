/**
 * A settled task's transcript, which replay leaves out until its view opens.
 *
 * Replay sends one `task_frames_omitted` event per task and turn in place of
 * the transcript, with what the thread's row for the task draws. A lane's
 * events split there: everything up to the last one still unread waits on the
 * history entry (`deferred`), and only what follows is projected, so a
 * transcript is never drawn with a gap in it. What a view has read is kept in
 * the history store (`readFrames`), so a reload or an older page that sends
 * the same stand-in again draws it whole.
 */
import type { SSEEvent, SubagentHistoryEntry } from '../types';
import { countToolCalls } from './subagentMetrics';
import type { TaskRun } from './taskRuns';

/** The frames read for each stand-in, by `omittedKey`. */
export type ReadFrames = Map<string, SSEEvent[]>;

export const isOmitted = (event: SSEEvent): boolean => event.event === 'task_frames_omitted';

/** The response keeps a turn sent again apart from the one it replaced, and
 *  the count a turn whose task has run again since. */
export const omittedKey = (event: SSEEvent): string =>
  `${event.agent}:${event.turn_index}:${event.response_id ?? ''}:${event.frame_count}`;

/** The frames a read returned for a stand-in, or null when they are not the
 *  ones it stands for: the server could not rebuild the turn, or the turn was
 *  sent again since. Frames past its count are of a run that came after it. */
export function framesOf(event: SSEEvent, items: readonly { event: string; data: Record<string, unknown> }[] = []): SSEEvent[] | null {
  const count = event.frame_count ?? 0;
  if (items.length < Math.max(1, count)) return null;
  if ((items[0].data?.response_id ?? null) !== (event.response_id ?? null)) return null;
  return items.slice(0, count || undefined).map((item) => ({ ...item.data, event: item.event }) as SSEEvent);
}

/** What the thread reads whether or not the transcript is there. */
const isThreadsOwn = (event: SSEEvent): boolean =>
  event.event === 'workflow_lifecycle' || (event.event === 'context_window' && event.action === 'token_usage');

/** A lane's events as they project now, and those that wait to be read. */
export function splitDeferred(events: SSEEvent[], read: ReadFrames): { ready: SSEEvent[]; deferred: SSEEvent[] } {
  const cut = events.findLastIndex((event) => isOmitted(event) && !read.has(omittedKey(event))) + 1;
  const before = events.slice(0, cut);
  return {
    ready: [
      ...before.filter(isThreadsOwn),
      ...events.slice(cut).flatMap((event) => (isOmitted(event) ? read.get(omittedKey(event)) ?? [] : [event])),
    ],
    deferred: before.filter((event) => !isThreadsOwn(event)),
  };
}

/** The tool calls the deferred events hold. */
export function countDeferredCalls(deferred: SSEEvent[] | undefined): number {
  return (deferred ?? []).reduce((total, event) => {
    if (isOmitted(event)) return total + (event.tool_call_count ?? 0);
    return total + (event.event === 'tool_calls' ? event.tool_calls?.length ?? 0 : 0);
  }, 0);
}

/**
 * The tool calls of a task drawn from `messages`, over the entry holding what
 * is still to be read. A run settled in this view can be in both, on its card
 * and in what a reload left out: with the newest run projected, the entry
 * counts the whole task.
 */
export function countTaskCalls(
  messages: Parameters<typeof countToolCalls>[0],
  entry: Partial<Pick<SubagentHistoryEntry, 'deferred' | 'toolCalls' | 'projectedRunStartedMs'>> | undefined,
  newest: TaskRun | undefined,
): number {
  const drawn = countToolCalls(messages);
  if (!entry?.deferred) return drawn;
  const covered = newest?.startedAtMs !== undefined && newest.startedAtMs <= (entry.projectedRunStartedMs ?? -Infinity);
  return covered ? Math.max(drawn, entry.toolCalls ?? 0) : drawn + countDeferredCalls(entry.deferred);
}

/** The prose the newest deferred run closed on. */
export function deferredClosingText(deferred: SSEEvent[] | undefined): string | undefined {
  return deferred?.at(-1)?.closing_text || undefined;
}
