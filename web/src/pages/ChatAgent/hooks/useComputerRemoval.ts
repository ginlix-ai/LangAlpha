/**
 * A computer's removal while workspaces, and then Home, move off it first.
 *
 * The server runs it once accepted, one move after another, so every surface
 * reads how far it is from the server: closing the dialog stops nothing, and
 * reopening it, or the page, shows the same removal still going.
 */
import { queryOptions, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';

import { isClientError, retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import type { ComputerRemoval } from '@/types/api';

import { getComputerRemoval } from '../utils/api';
import { invalidateMachine } from './useComputers';
import { WORKSPACE_MOVE_POLL_MS } from './useWorkspaceMove';

/** Still going: something has yet to move off the computer. */
export function isRemovalActive(removal: ComputerRemoval | null | undefined): removal is ComputerRemoval {
  return removal?.state === 'moving_workspaces' || removal?.state === 'waiting_for_home';
}

/** Each move that starts or ends changes where a workspace is, what fills each disk, and which move is Home's. */
function refreshMoved(queryClient: QueryClient): void {
  invalidateMachine(queryClient);
  void queryClient.invalidateQueries({ queryKey: queryKeys.computers.storageAll() });
  void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceMoves.all });
}

/** `onRow` is what the first read is compared with, where nothing was read or accepted here before it. */
function removalQuery(queryClient: QueryClient, computerId: string, onRow?: ComputerRemoval | null) {
  const queryKey = queryKeys.computers.removal(computerId);
  return queryOptions<ComputerRemoval | null>({
    queryKey,
    queryFn: async () => {
      const before = queryClient.getQueryData<ComputerRemoval | null>(queryKey) ?? onRow;
      const removal = await getComputerRemoval(computerId);
      if (before && (before.move_id !== removal.move_id || before.state !== removal.state)) refreshMoved(queryClient);
      return removal;
    },
    staleTime: 0,
    retry: retryUnlessClientError,
  });
}

/**
 * The removal `computerId` has under way, or how its last one ended; null
 * when there is none to show. `onRow` is what its row in the list says, which
 * is how one asked for before this page loaded is picked up.
 */
export function useComputerRemoval(computerId: string | null, onRow: ComputerRemoval | null | undefined) {
  const queryClient = useQueryClient();
  const active = (read: ComputerRemoval | null | undefined) => isRemovalActive(read === undefined ? onRow : read);
  const { data = onRow ?? null } = useQuery({
    ...removalQuery(queryClient, computerId ?? '', onRow),
    enabled: (query) => !!computerId && active(query.state.data),
    refetchInterval: (query) => (active(query.state.data) ? WORKSPACE_MOVE_POLL_MS : false),
  });
  return data;
}

/** Forget what was read of the computer's removal, for its row to say how that stands. */
export function forgetRemoval(queryClient: QueryClient, computerId: string): void {
  queryClient.removeQueries({ queryKey: queryKeys.computers.removal(computerId) });
}

/** Forget how an earlier removal ended, for its row to say; one still going is kept. */
export function forgetEndedRemoval(queryClient: QueryClient, computerId: string): void {
  const read = queryClient.getQueryData<ComputerRemoval | null>(queryKeys.computers.removal(computerId));
  if (!isRemovalActive(read)) forgetRemoval(queryClient, computerId);
}

/** Show no removal of the computer, whatever its row still says of the last one. */
export function clearComputerRemoval(queryClient: QueryClient, computerId: string): void {
  queryClient.setQueryData(queryKeys.computers.removal(computerId), null);
}

/**
 * How many reads in a row the server may refuse before the removal is taken as
 * lost sight of. It is accepted by then and goes on without them, so a read
 * that only failed, however often, is asked again until it says how it ended.
 */
const REFUSED_READS_MAX = 5;

/** The longest wait between two reads, once they have been failing. */
const MISSED_READ_WAIT_MAX_MS = 30_000;

/**
 * Follow a removal the server accepted, `accepted` shown until it is first
 * read, and resolve with how it ended, whoever else is reading it. One already
 * ended as `accepted` says is not read again.
 */
export async function followRemoval(queryClient: QueryClient, computerId: string, accepted: ComputerRemoval): Promise<ComputerRemoval> {
  queryClient.setQueryData(queryKeys.computers.removal(computerId), accepted);
  refreshMoved(queryClient);
  if (!isRemovalActive(accepted)) return accepted;
  let missed = 0;
  for (let refused = 0; ;) {
    try {
      const removal = await queryClient.fetchQuery(removalQuery(queryClient, computerId));
      if (removal && !isRemovalActive(removal)) return removal;
      missed = 0;
      refused = 0;
    } catch (err) {
      missed += 1;
      refused = isClientError(err) ? refused + 1 : 0;
      if (refused >= REFUSED_READS_MAX) throw err;
    }
    const wait = Math.min(WORKSPACE_MOVE_POLL_MS * 2 ** missed, MISSED_READ_WAIT_MAX_MS);
    await new Promise((resolve) => setTimeout(resolve, wait));
  }
}
