import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { toast } from '@/components/ui/use-toast';
import { invalidateMcpFanout } from '@/hooks/mcpFanout';
import { invalidateSkillFanout } from '@/hooks/useSkills';
import { queryKeys } from '@/lib/queryKeys';
import {
  formatApiErrorDetail,
  setBuiltinMcpServerNewWorkspaces,
  setMcpCatalogServerNewWorkspaces,
  setSkillNewWorkspaces,
  setWorkspaceMcpServerEnabled,
  setWorkspaceSkillEnabled,
} from '@/pages/ChatAgent/utils/api';
import { runBulk } from '../utils/bulkRun';
import type { ReachChange } from '../utils/reachDraft';

/** What a reach is saved on. A brokerage is a `server`: its row is one. */
export type ReachKind = 'builtin' | 'server' | 'skill';

const NEW_WORKSPACES = {
  builtin: setBuiltinMcpServerNewWorkspaces,
  server: setMcpCatalogServerNewWorkspaces,
  skill: setSkillNewWorkspaces,
} as const;

/**
 * Saves the workspaces one connector or skill is on in, as a single step over
 * the per-workspace switches. Every write is tried whatever the others did,
 * the lists are read once at the end, and only then does it answer: the page
 * compares its draft against them, so a write that failed is still there to
 * save again, and a list that could not be read keeps the draft on the page
 * rather than showing the old choice as saved.
 */
export function useSaveReach(kind: ReachKind, name: string) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const [saving, setSaving] = useState(false);

  async function save(change: ReachChange): Promise<boolean> {
    setSaving(true);
    const setIn = kind === 'skill' ? setWorkspaceSkillEnabled : setWorkspaceMcpServerEnabled;
    const writes: Array<() => Promise<unknown>> = change.toggles.map(
      ({ workspaceId, enabled }) =>
        () => setIn(workspaceId, name, enabled),
    );
    const { newWorkspaces } = change;
    if (newWorkspaces !== null) writes.push(() => NEW_WORKSPACES[kind](name, newWorkspaces));
    const { failed } = await runBulk(writes, (write) => write());

    if (kind === 'skill') invalidateSkillFanout(queryClient);
    else invalidateMcpFanout(queryClient);
    const list =
      kind === 'skill'
        ? queryKeys.skills.list(true, null, true)
        : kind === 'builtin'
          ? queryKeys.mcp.builtins()
          : queryKeys.mcp.catalog();
    // Joins the read the invalidation started rather than sending a second.
    let unread: { error: unknown } | null = null;
    try {
      await queryClient.refetchQueries(
        { queryKey: list, exact: true, type: 'active' },
        { cancelRefetch: false, throwOnError: true },
      );
    } catch (error) {
      unread = { error };
    } finally {
      setSaving(false);
    }
    const problem = failed[0] ?? unread;
    if (!problem) return true;
    toast({
      variant: 'destructive',
      title: failed.length
        ? t('plugins:reach.saveFailed', { count: failed.length })
        : t('plugins:reach.notReread'),
      description: formatApiErrorDetail(problem.error, t),
    });
    return false;
  }

  return { saving, save };
}
