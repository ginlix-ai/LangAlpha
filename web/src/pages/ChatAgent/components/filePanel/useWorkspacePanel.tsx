/**
 * The workspace's panel as a page without a thread of its own holds it, the
 * workspace's page and a group chat alike: its files (a sibling's in their
 * place after a link to one), the asks that point it, the drafts it leaves
 * through, its System filter, and the providers its documents read. The host
 * draws `FilePanel` with `props` inside `scope`, adding what is its own.
 */
import { useCallback, useEffect, useMemo, useState, type ReactNode } from 'react';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { LinkActionsContext, NO_LINK_ACTIONS } from '../../contexts/LinkActionsContext';
import { WorkspaceProvider } from '../../contexts/WorkspaceContext';
import { useComputerFolders } from '../../hooks/useComputerFolders';
import { usePanelFiles } from '../chatView/usePanelFiles';
import { usePanelAsks, usePanelLinkOpen, usePanelOpen } from '../chatView/usePanelLinks';
import type { UnsequencedTarget } from './types';

export function useWorkspacePanel({ workspaceId, workspaceName, isHome, onLand }: {
  workspaceId: string;
  /** The view's own workspace, which the way back from a sibling is labelled with. */
  workspaceName?: string | null;
  isHome: boolean;
  /** Runs as each ask lands: a host that opens the panel for it. */
  onLand?: (target: UnsequencedTarget) => void;
}) {
  // Show system files in FilePanel (.agents/, code/, tools/, etc.)
  const [showSystemFiles, setShowSystemFiles] = useState(() => localStorage.getItem('filePanel.showSystemFiles') === 'true');
  const files = usePanelFiles({ isHome, workspaceId, workspaceName, includeSystem: showSystemFiles });
  const { override, setOverride, shownWorkspaceId, panelAccess } = files;
  // A path names a sibling by its folder from the workspace it was written
  // in: the view's own for the link router, the shown one's for the
  // documents the panel renders.
  const folders = useComputerFolders(workspaceId);
  const panelFolders = useComputerFolders(shownWorkspaceId);
  const asks = usePanelAsks();
  const { askPanel, leaveFiles } = asks;
  const land = useCallback((target: UnsequencedTarget) => {
    askPanel(target);
    onLand?.(target);
  }, [askPanel, onLand]);
  const openInPanel = usePanelOpen({ workspaceId, override, setOverride, land, leave: leaveFiles });
  const handleOpenFile = usePanelLinkOpen(openInPanel, folders);
  // The panel's documents read Drive links as the chat's replies do: text where the person has no Drive.
  const driveOn = useFeatureEnabled('drive');
  const links = useMemo(() => ({ ...NO_LINK_ACTIONS, drive: driveOn }), [driveOn]);
  // A host that stays mounted from one workspace to the next: a sibling the
  // last one's panel showed need not be a sibling of this one.
  useEffect(() => {
    setOverride(null);
  }, [workspaceId, setOverride]);

  const props = {
    workspaceId: shownWorkspaceId ?? workspaceId,
    onLeaveGuardChange: asks.handleFilesLeaveGuardChange,
    target: asks.panelTarget,
    onTargetHandled: asks.handleTargetHandled,
    onTargetMemoryHandled: asks.handleTargetMemoryHandled,
    onOpenFile: handleOpenFile,
    persistTabs: false,
    files: files.files,
    filesTruncated: files.truncated,
    filesLoading: files.loading,
    filesError: files.error,
    onRefreshFiles: files.refresh,
    showSystemFiles,
    onToggleSystemFiles: () => {
      setShowSystemFiles((v) => {
        localStorage.setItem('filePanel.showSystemFiles', String(!v));
        return !v;
      });
    },
    readOnly: panelAccess.readOnly,
    singleFileMode: panelAccess.singleFileMode,
    onReturnHome: panelAccess.onReturnHome,
    returnLabel: panelAccess.returnLabel,
    // The listing's backup says so here as in a thread's panel.
    filesSource: panelAccess.filesSource,
  };
  const scope = (panel: ReactNode) => (
    <WorkspaceProvider workspaceId={shownWorkspaceId} downloadFile={null} folders={panelFolders}>
      <LinkActionsContext value={links}>{panel}</LinkActionsContext>
    </WorkspaceProvider>
  );
  return { files, showSystemFiles, askPanel, leaveFiles, openInPanel, handleOpenFile, props, scope };
}
