/**
 * The feed's `command_progress`, the one live frame that carries a job's
 * progress: the server follows each job on a computer and publishes it to
 * the user feed while the call runs, once it is handed off, and for a
 * subagent's job alike, with `ended` when the job ends.
 */
import { cleanRecord, cleanSlotName, type TimedRecord } from './records';
import { applyLiveRecords, endJob } from './store';

function str(value: unknown): string | undefined {
  return typeof value === 'string' && value ? value : undefined;
}

/**
 * A frame's record at its server time: the frame's, or, for a record sent
 * only for the data an earlier event held back, that event's own `at`, with
 * its age since, so the slot is not taken as heard from now.
 */
function timed(raw: unknown, frameAt: number): TimedRecord | null {
  const record = cleanRecord(raw);
  if (!record) return null;
  const own = (raw as { at?: unknown }).at;
  if (typeof own === 'number' && Number.isFinite(own) && own < frameAt) {
    return { record, at: own, ageMs: (frameAt - own) * 1000 };
  }
  return { record, at: frameAt, ageMs: 0 };
}

/**
 * `{thread_id, workspace_id, run_id, command_id, tool_call_id, computer_id,
 * agent, records, removed, at}`, and `ended: true` with no records at the end.
 * A record carries an `at` of its own when it is sent only for the data an
 * earlier event held back, at that event's time.
 * `removed` names the slots the server dropped from the job to make room, as
 * `{kind, id}`, which go before the records are laid over. The envelope's ids
 * may be null; records the frame cannot place in time
 * (no numeric `at`) are dropped. `agent` is the lane the job's call runs on,
 * `main` or `task:<id>`, which with the thread names the call. `ended` comes
 * only for a job that showed progress; one that never did ends by its call's
 * result or the commands read.
 */
export function applyCommandProgressFrame(frame: Record<string, unknown>): void {
  const commandId = str(frame.command_id);
  if (!commandId) return;
  const { at } = frame;
  if (typeof at === 'number' && Number.isFinite(at)) {
    const records = Array.isArray(frame.records) ? frame.records.flatMap((raw: unknown) => timed(raw, at) ?? []) : [];
    const removed = Array.isArray(frame.removed) ? frame.removed.flatMap((raw: unknown) => cleanSlotName(raw) ?? []) : [];
    if (records.length || removed.length) {
      applyLiveRecords(
        { commandId, toolCallId: str(frame.tool_call_id), threadId: str(frame.thread_id), agent: str(frame.agent) },
        records,
        at,
        undefined,
        removed,
      );
    }
  }
  if (frame.ended === true) endJob(commandId);
}
