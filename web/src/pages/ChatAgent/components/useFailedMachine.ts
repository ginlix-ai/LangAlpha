import { useWorkspace } from '@/hooks/useWorkspace';
import type { Computer } from '@/types/api';
import type { StructuredError } from '@/utils/rateLimitError';

import { useWorkspaceId } from '../contexts/WorkspaceContext';
import { useComputer } from '../hooks/useComputers';
import { awayMachineOf, type AwayMachine } from '../utils/computerAway';

/**
 * The machine that failed a turn, as its card names it: the computer the
 * failure names, else the workspace's, since a Chief of Staff works on
 * computers other than the one its page shows. A shared view has no
 * workspace, so its card names none.
 */
export function useFailedMachine(err: StructuredError): {
  workspaceId: string | null;
  computerId: string | null;
  computer: Computer | null | undefined;
  /** It is the one the workspace is on. */
  own: boolean;
  machine: AwayMachine;
} {
  const workspaceId = useWorkspaceId();
  const { data: workspace } = useWorkspace(workspaceId);
  const named = err.computer;
  const computerId = workspaceId ? named?.id ?? workspace?.computer_id ?? null : null;
  const { data: computer } = useComputer(computerId);
  // One the list read does not hold (null, not still loading) is named as
  // the failure named it.
  const machine = computer === null && named?.name
    ? { ...awayMachineOf(null), name: named.name }
    : awayMachineOf(computer);
  return { workspaceId, computerId, computer, own: !!computerId && computerId === workspace?.computer_id, machine };
}
