/**
 * Carrying a workspace on from its last backup on a cloud computer, for a
 * chat whose own machine cannot run it now.
 */
import { useState, type ReactNode } from 'react';

import { MountOnceOpen } from '@/components/MountOnceOpen';
import { useWorkspace } from '@/hooks/useWorkspace';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { lazyWithMotion } from '@/lib/lazyWithMotion';
import type { Workspace } from '@/types/api';

import { useComputers } from '../../hooks/useComputers';
import { liveComputers, takesWorkspaces } from '../../utils/computerStatus';

const MoveWorkspaceDialog = lazyWithMotion(() => import('../MoveWorkspaceDialog'));

interface CloudRestore {
  /** Asks whether to restore it there; null where that can't be offered. */
  open: (() => void) | null;
  /** The question, for the caller to draw. */
  dialog: ReactNode;
}

/** `enabled` where the machine is known not to run it, so nothing is read before. */
export function useCloudRestore(workspaceId: string | null, enabled: boolean): CloudRestore {
  const { data: workspace } = useWorkspace(workspaceId);
  const cloudId = useCloudComputer(enabled ? workspace : undefined);
  const [movingTo, setMovingTo] = useState<string | null>(null);
  return {
    open: cloudId ? () => setMovingTo(cloudId) : null,
    dialog: (
      <MountOnceOpen open={!!movingTo}>
        <MoveWorkspaceDialog
          target={movingTo && workspaceId && workspace ? { workspace_id: workspaceId, name: workspace.name, computer_id: workspace.computer_id } : null}
          restoreOn={movingTo}
          onClose={() => setMovingTo(null)}
        />
      </MountOnceOpen>
    ),
  };
}

/** The cloud computer the workspace can carry on from its backup on, or null:
 *  Home has a stand-in of its own, and a workspace with no backup would lose
 *  its files. */
function useCloudComputer(workspace: Workspace | undefined): string | null {
  const { data } = useComputers({ enabled: !!workspace });
  if (!workspace?.files_backed_up_at || isHomeWorkspace(workspace)) return null;
  const computers = liveComputers(data?.computers);
  // Only the owner of the machine it is on may move it.
  if (!computers.some((c) => c.computer_id === workspace.computer_id && c.kind === 'ssh')) return null;
  const clouds = computers.filter((c) => c.kind !== 'ssh' && takesWorkspaces(c));
  return (clouds.find((c) => c.status === 'running') ?? clouds[0])?.computer_id ?? null;
}
