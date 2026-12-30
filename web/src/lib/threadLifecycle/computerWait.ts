/**
 * Each thread's wait for its computer (`ComputerWait`), kept in the query
 * cache and only ever written: by the thread's status as its history loads,
 * by the `run_end` that parked the turn, and by the user feed when another run
 * takes the thread over or the wait ends without one. Nothing polls it.
 */
import { skipToken, useQuery, type QueryClient } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';
import { readComputerWait, type ComputerWait } from '@/pages/ChatAgent/session/computerWait';
import { getWorkflowStatus } from '@/pages/ChatAgent/utils/api/workflowStatus';

/** `ended`: the turn waits no more, and what came of it is not on screen until
 *  the thread loads again. `shown`: it is, so a late word of this wait's end
 *  changes nothing, while one of another wait's does. */
export type KnownWait = ComputerWait & { ended?: true; shown?: true };

const known = (qc: QueryClient, threadId: string) =>
  qc.getQueryData<KnownWait>(queryKeys.threads.computerWait(threadId));

export function putComputerWait(qc: QueryClient, threadId: string | null, wait: ComputerWait | null): void {
  if (!threadId || threadId === '__default__') return;
  const before = known(qc, threadId);
  // A thread that never waited gets no entry, and a run whose wait ended never
  // waits again: whatever still says so was sent before the end.
  if (wait === null ? !before : before?.ended && before.runId === wait.runId) return;
  qc.setQueryData<KnownWait>(queryKeys.threads.computerWait(threadId), wait ?? { ...before!, ended: true, shown: true });
}

/** Marks the thread's wait ended, for a view of it to load what came of it. */
export function endComputerWait(qc: QueryClient, threadId: string, isIt: (waitingRunId: string) => boolean = () => true): void {
  const wait = known(qc, threadId);
  if (wait && !wait.ended && isIt(wait.runId)) {
    qc.setQueryData<KnownWait>(queryKeys.threads.computerWait(threadId), { ...wait, ended: true });
  }
}

/** The server ended the wait of `runId`. A page opened as the day ran out knows
 *  no wait, yet read its message as stopped rather than as never sent. */
export function computerWaitOver(qc: QueryClient, threadId: string, runId?: string | null): void {
  const wait = known(qc, threadId);
  if (runId && (!wait || (wait.shown && wait.runId !== runId))) {
    qc.setQueryData<KnownWait>(queryKeys.threads.computerWait(threadId), {
      runId, userId: null, computerId: null, computerName: null, began: true, answersWithout: false, outage: false, ended: true,
    });
  } else endComputerWait(qc, threadId, (waiting) => !runId || waiting === runId);
}

/** Called before a status read of a thread whose view does not load for it:
 *  what takes the wait off its answer. A wait that changed meanwhile is newer
 *  than the read, and stands. */
export function computerWaitReader(qc: QueryClient, threadId: string): (waitingForComputer: unknown) => void {
  const asked = known(qc, threadId);
  return (waitingForComputer) => {
    if (known(qc, threadId) !== asked) return;
    const wait = readComputerWait(waitingForComputer);
    if (wait) putComputerWait(qc, threadId, wait);
    else endComputerWait(qc, threadId);
  };
}

/** Asks the server about the waits shown, each thread's or `threadId`'s: an
 *  end told while this page heard nothing would leave one waiting for good. */
export async function rereadComputerWaits(qc: QueryClient, threadId?: string): Promise<void> {
  const shown = qc.getQueriesData<KnownWait>({ queryKey: threadId ? queryKeys.threads.computerWait(threadId) : queryKeys.threads.computerWaits() });
  await Promise.all(shown.map(async ([key, wait]) => {
    if (!wait || wait.ended) return;
    const tid = key[key.length - 1] as string;
    try {
      const read = computerWaitReader(qc, tid);
      read((await getWorkflowStatus(tid)).waiting_for_computer);
    } catch {
      // Asked again at the next reconnect.
    }
  }));
}

/** A send joined the turn that waits as `runId`. A view with nothing to catch
 *  it up (a side chat) may not know of that wait yet, so the status says. */
export async function learnComputerWait(qc: QueryClient, threadId: string | null, runId: string | null): Promise<void> {
  if (!threadId || !runId || known(qc, threadId)?.runId === runId) return;
  const read = computerWaitReader(qc, threadId);
  try {
    read((await getWorkflowStatus(threadId)).waiting_for_computer);
  } catch {
    // The message is queued all the same, and the next load says why.
  }
}

export function useComputerWait(threadId: string | null | undefined): KnownWait | null {
  const { data } = useQuery<KnownWait>({
    queryKey: queryKeys.threads.computerWait(threadId ?? ''),
    queryFn: skipToken,
    // Only ever written, so nothing may drop it while the page is open.
    gcTime: Infinity,
  });
  return data && !data.shown ? data : null;
}
