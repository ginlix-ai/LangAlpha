import { useMemo, useState } from 'react';
import type { BackupResult } from './types';

/** What a workspace's upload, delete and backup show while they run, and what came of them. */
interface WorkspaceWork {
  /** A percentage while the bytes go up, then `uploadSaving` while the workspace takes the file. */
  uploadProgress: number | null;
  uploadSaving: boolean;
  uploadError: string | null;
  deleteLoading: boolean;
  deleteError: string | null;
  /** Paths a delete took that the panel on screen has still to let go of. */
  deletedPaths: readonly string[];
  backingUp: boolean;
  backupResult: BackupResult | null;
  /** How many backups have finished, which tells the panel on screen to read the file marks again. */
  backupsDone: number;
}

const NO_WORK: WorkspaceWork = {
  uploadProgress: null, uploadSaving: false, uploadError: null,
  deleteLoading: false, deleteError: null, deletedPaths: [],
  backingUp: false, backupResult: null, backupsDone: 0,
};

type WorkChange = Partial<WorkspaceWork> | ((now: WorkspaceWork) => Partial<WorkspaceWork>);

/** The work a panel started, by the workspace it runs in. */
export interface PanelWork {
  of: (workspaceId: string) => WorkspaceWork;
  put: (workspaceId: string, change: WorkChange) => void;
  /** The uploads running. One at a time in a workspace: a second would share the one progress bar. */
  uploads: Map<string, AbortController>;
}

/**
 * Held above the mount a workspace gets (`FilePanel`), since what the reader
 * started runs on while the panel shows another one: its progress, its cancel
 * and what came of it are there on the way back, and say nothing meanwhile.
 */
export function usePanelWork(): PanelWork {
  const [held, setHeld] = useState<Readonly<Record<string, WorkspaceWork>>>({});
  const [uploads] = useState(() => new Map<string, AbortController>());
  return useMemo(() => ({
    of: (workspaceId) => held[workspaceId] ?? NO_WORK,
    put: (workspaceId, change) => setHeld((prev) => {
      const now = prev[workspaceId] ?? NO_WORK;
      return { ...prev, [workspaceId]: { ...now, ...(typeof change === 'function' ? change(now) : change) } };
    }),
    uploads,
  }), [held, uploads]);
}
