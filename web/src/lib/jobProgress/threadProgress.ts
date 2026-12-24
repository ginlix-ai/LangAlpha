/**
 * The thread's progress read, `GET /threads/{id}/progress`: every job the
 * server follows in the thread, in its call or handed off, with the latest
 * record of each slot. A reload draws the jobs from it at once, and the feed
 * keeps them live from there.
 */
import { skipToken, useQuery } from '@tanstack/react-query';
import { api } from '@/api/client';
import { authSessionCheck } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { isValidUuid } from '@/pages/ChatAgent/utils/uuid';
import type { CommandRun } from '@/types/commands';
import { cleanSnapshotRecord } from './records';
import { FORGET_AFTER_MS, syncThreadProgress, type ReadJob } from './store';

/**
 * While a job runs, its progress is read again this often, so a job too quiet
 * to send a record is still heard of and never forgotten while it runs.
 */
const READ_AGAIN_MS = FORGET_AFTER_MS / 3;

function isObject(value: unknown): value is Readonly<Record<string, unknown>> {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

/** A job of the read, or null for one malformed. */
function readJob(raw: unknown): ReadJob | null {
  if (!isObject(raw) || typeof raw.command_id !== 'string' || !raw.command_id || !Array.isArray(raw.records)) return null;
  const { tool_call_id: toolCallId, agent } = raw;
  if (toolCallId !== null && toolCallId !== undefined && typeof toolCallId !== 'string') return null;
  if (agent !== null && agent !== undefined && typeof agent !== 'string') return null;
  return {
    commandId: raw.command_id,
    toolCallId: toolCallId || undefined,
    // The call's lane: a call id repeats across lanes, so a job read without it could be drawn on another lane's call.
    agent: agent || undefined,
    // Each in the order its slot first appeared, with its own server `at` and its `age_s` since then.
    records: raw.records.flatMap((record: unknown) => cleanSnapshotRecord(record) ?? []),
  };
}

/**
 * The thread's followed jobs, their records cleaned. Throws on a body that is
 * not a read, as on a failed read (503 when the server could not read its
 * registry), so neither ends a job: a job left out of a read has ended only
 * when the read answered whole.
 */
export async function fetchThreadProgress(threadId: string): Promise<ReadJob[]> {
  const { data } = await api.get<unknown>(`/api/v1/threads/${encodeURIComponent(threadId)}/progress`);
  const raw = isObject(data) && Array.isArray(data.jobs) ? data.jobs : null;
  const jobs = raw?.map(readJob);
  if (!jobs || jobs.some((job) => job === null)) throw new Error('Malformed progress read');
  return jobs.flatMap((job) => job ?? []);
}

/**
 * The read, laid over the store as it lands, unless the account signed out or
 * switched while it was out: clearing the query cache does not stop a read
 * already sent, and the last account's jobs must not return to a reset store.
 */
async function readThreadProgress(threadId: string): Promise<ReadJob[]> {
  const sameSession = authSessionCheck();
  const startedAt = Date.now();
  const read = await fetchThreadProgress(threadId);
  if (sameSession()) syncThreadProgress(threadId, read, startedAt);
  return read;
}

/**
 * Read the thread's progress into the job progress store while there is a
 * job to draw: the chat is in front and a turn, a background command or a
 * background subagent runs. Under the threads prefix, so a feed resync reads
 * it again while it is wanted. An older server has no such read; the feed
 * alone draws progress then.
 */
export function useThreadProgress(
  threadId: string | null | undefined,
  { active, turnRunning, subagentsRunning, commands }: {
    active: boolean;
    turnRunning: boolean;
    subagentsRunning: boolean;
    commands: readonly Pick<CommandRun, 'status'>[];
  },
): void {
  const running = turnRunning || subagentsRunning || commands.some((command) => command.status === 'running');
  const thread = active && running && isValidUuid(threadId) ? threadId : null;
  useQuery({
    queryKey: queryKeys.threads.progress(thread ?? ''),
    queryFn: thread ? () => readThreadProgress(thread) : skipToken,
    staleTime: 0,
    refetchInterval: READ_AGAIN_MS,
    retry: false,
  });
}
