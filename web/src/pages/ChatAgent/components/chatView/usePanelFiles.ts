import { useCallback, useState } from 'react';
import { useWorkspaceFiles } from '../../hooks/useWorkspaceFiles';

/**
 * Which workspace's files the chat's file panel shows. A view shows its own
 * unless a link named another workspace's. Those are the reader's own files
 * too, so the panel does with them all it does with the view's (comments,
 * versions, edits, the tree), and only says whose they are and how to get back.
 *
 * `refreshAfterWrite` lists the view's own files again, and another
 * workspace's while they are on screen, since a turn can write in either. It
 * starts neither computer: a write replayed into a thread opened later finds
 * it stopped.
 */
export function usePanelFiles({ isHome, workspaceId, workspaceName = null, includeSystem }: {
  isHome: boolean;
  workspaceId: string;
  /** The view's own workspace, which the way back from a sibling is labelled with; Home's says Home. */
  workspaceName?: string | null;
  includeSystem: boolean;
}) {
  const [override, setOverride] = useState<string | null>(null);
  const shownId = override ?? workspaceId;
  const showsSibling = !!override && override !== workspaceId;
  const shown = useWorkspaceFiles(shownId, { includeSystem });
  // An @-mention is a bare path the agent reads in its own folder, so the
  // composer offers the view's own files even while the panel shows a sibling's.
  const own = useWorkspaceFiles(showsSibling ? workspaceId : null, { includeSystem });
  const workspace = showsSibling ? own : shown;
  const refreshShown = shown.refreshInBackground;
  const refreshOwn = own.refreshInBackground;
  const refreshAfterWrite = useCallback(async () => {
    await Promise.all([refreshShown(), refreshOwn()]);
  }, [refreshShown, refreshOwn]);

  return {
    override,
    setOverride,
    /** The workspace the panel lists. */
    shownWorkspaceId: shownId,
    files: shown.files,
    truncated: shown.truncated,
    loading: shown.loading,
    error: shown.error,
    refresh: shown.refresh,
    mentionFiles: workspace.files,
    mentionFilesLoading: workspace.loading,
    refreshAfterWrite,
    /** What every `FilePanel` mount takes of whose files it shows. */
    panelOrigin: {
      onReturnHome: showsSibling ? () => setOverride(null) : null,
      returnLabel: showsSibling && !isHome ? workspaceName : null,
      filesSource: shown.source,
    },
  };
}
