// Where new work goes and how it starts, apart from the rest of the verbs: the
// desktop shell's menu starts threads with these before the palette, or its
// copy, has loaded.
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useChatRoute } from '@/components/Sidebar/useChatRoute';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { homeWorkspaceQuery } from '@/hooks/useHomeWorkspace';
import { useSharedWorkspaces } from '@/hooks/useSharedWorkspaces';
import { useWorkspaceLabel } from '@/hooks/useWorkspaceLabel';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import type { NewWork, Verbs } from './rows';

/**
 * The workspaces the user can open, their own first and then those shared
 * with them (`sharedIds`), which the server lists apart, and Home as its own
 * lookup knows it.
 */
export function useWorkspaces() {
  const { data, isPending: homePending } = useQuery(homeWorkspaceQuery(useQueryClient()));
  const { data: all } = useAllWorkspaces({ sortBy: 'activity', includeHome: true });
  const { data: sharedList, enabled: sharedOn } = useSharedWorkspaces();
  const shared = sharedOn ? (sharedList?.workspaces ?? []).map((entry) => entry.workspace) : [];
  const sharedIds = new Set(shared.map((ws) => ws.workspace_id));
  const workspaces = [...(all?.workspaces ?? []), ...shared];
  return { workspaces, sharedIds, byId: new Map(workspaces.map((ws) => [ws.workspace_id, ws])), home: data, homePending };
}

/**
 * Where new work goes: the workspace on screen, else Home and its Chief of
 * Staff. A thread opened by its link names its workspace only once looked
 * up; until then the place is pending, so Enter waits rather than send new
 * work to Home, and no row names a place yet.
 */
export function usePlace(): NewWork {
  const { t } = useTranslation();
  const label = useWorkspaceLabel();
  const { currentWorkspaceId, resolvingWorkspace } = useChatRoute();
  const { workspaces, byId, home, homePending } = useWorkspaces();
  const workspaceId = currentWorkspaceId ?? home?.workspace_id ?? workspaces.find(isHomeWorkspace)?.workspace_id;
  // Outside a workspace on a cold load, Home may not be read yet either.
  const pending = resolvingWorkspace || (!workspaceId && homePending);
  const workspace = workspaceId ? byId.get(workspaceId) : undefined;
  return {
    workspaceId,
    pending,
    // With Home unread for good (its lookup failed), a new thread would open
    // in whichever workspace was in view last, so rows that start one are
    // left out. (A thread whose lookup fails is left for the chat home,
    // where Home is the place.)
    canStartThread: pending || !!workspaceId,
    where: pending
      ? undefined
      : (workspace ? isHomeWorkspace(workspace) : !currentWorkspaceId)
        ? t('agents.chiefOfStaff')
        : t('palette.analystIn', { workspace: label(workspace) }),
  };
}

/**
 * Open a new thread, in `fallbackWorkspaceId` unless told another, carrying
 * the workspace's name and status so the chat draws it before its own lookup
 * lands. The palette and the shell's New Thread menu item both start one here.
 */
export function useNewThread(fallbackWorkspaceId: string | undefined): Verbs['newThread'] {
  const navigate = useNavigate();
  const label = useWorkspaceLabel();
  const { byId } = useWorkspaces();
  return (workspaceId = fallbackWorkspaceId, draft = {}) => {
    const ws = workspaceId ? byId.get(workspaceId) : undefined;
    navigate('/chat/t/__default__', {
      state: {
        workspaceId,
        workspaceName: label(ws),
        workspaceStatus: ws?.status ?? null,
        draftMessage: draft.message,
        draftCommands: draft.commands,
      },
    });
  };
}
