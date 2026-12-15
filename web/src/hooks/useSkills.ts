import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import type { QueryClient } from '@tanstack/react-query';
import { queryKeys } from '../lib/queryKeys';
import { FAIL_FAST_OFFLINE } from '../lib/network';
import {
  deleteSkill,
  deleteWorkspaceSkill,
  getSkillContent,
  getSkillLimits,
  getSkills,
  moveSkill,
  setSkillCommand,
  setSkillEnabled,
  setWorkspaceSkillCommand,
  setWorkspaceSkillEnabled,
  uploadSkill,
  uploadWorkspaceSkill,
} from '../pages/ChatAgent/utils/api';

/**
 * React Query hooks for the merged skills tiers (platform + user +
 * workspace). Lives in hooks/ because chat-input's slash menu consumes the
 * list — the reason this is React Query at all: a mutation here must reach
 * that menu without a page reload. Every mutation invalidates the whole
 * `skills` prefix: a workspace change can alter the user view's shadowing
 * and vice versa, so per-scope invalidation would leave stale menus.
 */

/**
 * The one blast radius above, named: `queryKeys.skills.all`.
 *
 * Exported so a caller outside this module (a bulk skill action on the Plugins
 * page) takes this radius rather than the plugin-wide fan-out, which would also
 * drop the MCP and vault caches a skill change cannot have altered.
 */
export function invalidateSkillFanout(qc: QueryClient) {
  qc.invalidateQueries({ queryKey: queryKeys.skills.all });
  // Same reason as the MCP fanout: a plugin card's component chips are these
  // rows, so a delete or a customize here changes what the Plugins tab shows.
  qc.invalidateQueries({ queryKey: queryKeys.plugins.list() });
  // The subagents list says which preferred skills are gone.
  qc.invalidateQueries({ queryKey: queryKeys.subagents.all });
}

export function useSkills(
  opts: {
    includeDisabled?: boolean;
    workspaceId?: string | null;
    allScopes?: boolean;
    enabled?: boolean;
  } = {},
) {
  const { includeDisabled = false, workspaceId = null, allScopes = false, enabled = true } = opts;
  return useQuery({
    queryKey: queryKeys.skills.list(includeDisabled, workspaceId, allScopes),
    queryFn: () => getSkills({ includeDisabled, workspaceId, allScopes }),
    enabled,
    staleTime: 60_000,
  });
}

/** What an upload may hold here. The caps are the server's configuration, so
 * one read serves the page; until it lands (or if it fails) the upload
 * dialog checks against the stock caps and the server stays the judge. */
export function useSkillLimits() {
  return useQuery({
    queryKey: queryKeys.skills.limits(),
    queryFn: getSkillLimits,
    staleTime: 60 * 60_000,
  });
}

/** One file of a skill, SKILL.md by default, with its folder's listing, from
 * the copy `scope` names (`getSkillContent`): an organization skill may share
 * its name with one of the viewer's own. */
export function useSkillContent(
  name: string | null,
  scope: 'org' | (string & {}) | null = null,
  path = 'SKILL.md',
) {
  return useQuery({
    queryKey: queryKeys.skills.content(name ?? '', scope, path),
    queryFn: () => getSkillContent(name!, scope, path),
    enabled: !!name,
    staleTime: 60_000,
  });
}

/** Re-scope a skill (user tier ↔ one workspace). Whole-prefix invalidation:
 * a move changes the slash menu, the workspace views, and shadowing at once. */
export function useMoveSkill() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({
      name,
      fromWorkspaceId,
      toWorkspaceId,
    }: {
      name: string;
      fromWorkspaceId: string | null;
      toWorkspaceId: string | null;
    }) => moveSkill(name, fromWorkspaceId, toWorkspaceId),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

/** Workspace-scoped toggle. The workspace id rides in the vars rather than a
 * hook argument because the all-scopes Plugins list mixes rows from many
 * workspaces in one list; a fixed-workspace page just passes the same id. */
export function useToggleWorkspaceSkill() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({
      workspaceId,
      name,
      enabled,
    }: {
      workspaceId: string;
      name: string;
      enabled: boolean;
    }) => setWorkspaceSkillEnabled(workspaceId, name, enabled),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

export function useDeleteWorkspaceSkill() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ workspaceId, name }: { workspaceId: string; name: string }) =>
      deleteWorkspaceSkill(workspaceId, name),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

export function useUploadSkill() {
  const queryClient = useQueryClient();
  return useMutation({
    ...FAIL_FAST_OFFLINE,
    mutationFn: ({
      file,
      onProgress,
    }: {
      file: File;
      onProgress?: (percent: number) => void;
    }) => uploadSkill(file, onProgress ?? null),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

export function useToggleSkill() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ name, enabled }: { name: string; enabled: boolean }) =>
      setSkillEnabled(name, enabled),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

/** Re-alias a skill's slash trigger in any scope; the workspace id in the
 * vars routes workspace rows to their own endpoint. Whole-prefix
 * invalidation so the slash menu picks the new trigger up immediately. */
export function useSetSkillCommand() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({
      name,
      command,
      workspaceId,
    }: {
      name: string;
      command: string | null;
      workspaceId?: string | null;
    }) =>
      workspaceId
        ? setWorkspaceSkillCommand(workspaceId, name, command)
        : setSkillCommand(name, command),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

export function useDeleteSkill() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (name: string) => deleteSkill(name),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}

export function useUploadWorkspaceSkill(workspaceId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    ...FAIL_FAST_OFFLINE,
    mutationFn: ({
      file,
      onProgress,
    }: {
      file: File;
      onProgress?: (percent: number) => void;
    }) => uploadWorkspaceSkill(workspaceId, file, onProgress ?? null),
    onSuccess: () => {
      invalidateSkillFanout(queryClient);
    },
  });
}
