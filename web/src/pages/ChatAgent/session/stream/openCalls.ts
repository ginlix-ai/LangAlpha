/**
 * Whether a tool call is running is on its own record, which its row and its
 * panel both read (`isCallRunning`); neither asks what the turn is doing. So
 * what stops a turn says so here, on the calls it leaves without a result. A
 * thread runs one turn at a time, so that is every call still out, on
 * whichever bubble a drop or a pause left it.
 */

import type { CallState } from '../../components/callState';
import { newestTurn, projectTurns, type TurnLike } from '../../components/messageList/turnProjection';

/** `calls` with each `change` applies to replaced; the same object when none is. */
function patchCalls<P extends CallState>(
  calls: Record<string, P>,
  change: (call: P) => Partial<CallState> & { _createdAt?: number } | null,
): Record<string, P> {
  let next = calls;
  for (const [id, call] of Object.entries(calls)) {
    const patch = change(call);
    if (!patch) continue;
    if (next === calls) next = { ...calls };
    next[id] = { ...call, ...patch };
  }
  return next;
}

/** Ends the calls still out: no result is coming for them. */
export function endCalls<P extends CallState>(calls: Record<string, P>): Record<string, P> {
  return patchCalls(calls, (call) => (call.isInProgress ? { isInProgress: false, isPaused: false, isComplete: true } : null));
}

function patchMessages<T extends object>(
  messages: T[],
  patch: (calls: Record<string, CallState>) => Record<string, CallState>,
  on: (msg: T) => boolean = () => true,
): T[] {
  let changed = false;
  const next = messages.map((msg) => {
    const calls = (msg as { toolCallProcesses?: Record<string, CallState> }).toolCallProcesses;
    if (!calls || !on(msg)) return msg;
    const patched = patch(calls);
    if (patched === calls) return msg;
    changed = true;
    return { ...msg, toolCallProcesses: patched };
  });
  return changed ? next : messages;
}

/** The turn is over. A paused call is not out: it waits for the user, whatever ran since. */
export function endOpenCalls<T extends object>(messages: T[]): T[] {
  return patchMessages(messages, (calls) => patchCalls(calls, (call) => (
    call.isInProgress && !call.isPaused ? { isInProgress: false, isComplete: true } : null
  )));
}

/** The turn stopped for the user's answer, and what it left out waits with it. */
export function pauseOpenCalls<T extends object>(messages: T[]): T[] {
  return patchMessages(messages, (calls) => patchCalls(calls, (call) => (
    call.isInProgress && !call.isPaused && !call.toolCallResult ? { isPaused: true } : null
  )));
}

/** The answer was taken, so the calls that waited for it run, their time counted from now. */
export function resumePausedCalls<T extends object>(messages: T[], now: number): T[] {
  return patchMessages(messages, (calls) => patchCalls(calls, (call) => (
    call.isPaused ? { isPaused: false, _createdAt: now } : null
  )));
}

/**
 * Puts the calls a replay found no result for out again, `paused` when their
 * turn waits for the user. Only the newest turn's, by the turn each bubble is
 * on, since a turn the server started draws no opener of its own; and those of
 * the turn it carries on when it answers a pause. Every earlier call is over.
 */
export function reopenReplayedCalls<T extends TurnLike & { resumesPause?: boolean }>(messages: T[], paused: boolean): T[] {
  const projected = projectTurns(messages);
  const resumes = new Set(projected.filter(({ message }) => message.resumesPause).map(({ turnIndex }) => turnIndex));
  let from = newestTurn(messages) ?? 0;
  while (resumes.has(from)) from--;
  const open = new Set<T>(projected.filter(({ turnIndex }) => turnIndex !== null && turnIndex >= from).map(({ message }) => message));
  return patchMessages(messages, (calls) => patchCalls(calls, (call) => (
    !call.isComplete && !call.toolCallResult ? { isInProgress: true, isPaused: paused } : null
  )), (msg) => open.has(msg));
}
