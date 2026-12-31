/**
 * A computer's status as the user feed reports it. The server writes a
 * machine the user brings from its connection, which changes with nobody
 * acting here, so no per-computer status stream is open to hear it: the feed
 * is what carries it.
 */
import type { QueryClient } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';

import { invalidateRunningMachineReads } from '../hooks/useComputers';
import { patchComputerStatusInCaches } from './warmWorkspace';

/**
 * Writes the status, and since when it stopped, into every cache that shows
 * it, then reads the lists again for what else came with it (a failure),
 * and, once the machine is back, what it changes: its breakdown, Claude
 * Code's computers, and the files, which may have been its backup.
 */
export function applyComputerStatusEvent(queryClient: QueryClient, raw: Record<string, unknown>): void {
  const { computer_id: computerId, status, stopped_at: stoppedAt } = raw;
  if (typeof computerId !== 'string' || !computerId || typeof status !== 'string' || !status) return;
  // Absent from an older server, which leaves the cached time to the read.
  const since = typeof stoppedAt === 'string' || stoppedAt === null ? stoppedAt : undefined;
  patchComputerStatusInCaches(queryClient, computerId, status, since);
  invalidateComputerLists(queryClient);
  // A move gone on with on another device stops the computer; its report here is not read again on its own.
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.move(computerId) });
  if (status === 'running') invalidateRunningReads(queryClient, computerId);
}

/**
 * A machine's helper reported why it cannot connect, or its crash count grew.
 * Neither moves the status (a machine already stopped stays so; a crashed
 * helper is back within the status's grace), so the lists are read again for
 * the reason and checks the report brought, or the new count.
 */
export function applyComputerHealthEvent(queryClient: QueryClient): void {
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.lists() });
}

function invalidateRunningReads(queryClient: QueryClient, computerId: string | null): void {
  invalidateRunningMachineReads(queryClient, computerId);
  void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceFiles.all });
}

function invalidateComputerLists(queryClient: QueryClient): void {
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.lists() });
  void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.lists() });
}

/**
 * Reads again all a status event would: the feed has no replay, so a
 * connection that was down may have missed a change and left a dot wrong,
 * or a panel on the backup of a computer that has since started, which
 * nothing else reads again (a stopped computer's backup carries no away code
 * to poll on). Which machine came up is unknown, so every one's reads go.
 */
export function resyncComputers(queryClient: QueryClient): void {
  invalidateComputerLists(queryClient);
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.moves() });
  invalidateRunningReads(queryClient, null);
}
