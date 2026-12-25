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
 * save again.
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
    await queryClient.refetchQueries(
      { queryKey: list, exact: true, type: 'active' },
      { cancelRefetch: false },
    );
    setSaving(false);
    if (failed.length === 0) return true;
    toast({
      variant: 'destructive',
      title: t('plugins:reach.saveFailed', { count: failed.length }),
      description: formatApiErrorDetail(failed[0].error, t),
    });
    return false;
  }

  return { saving, save };
}
