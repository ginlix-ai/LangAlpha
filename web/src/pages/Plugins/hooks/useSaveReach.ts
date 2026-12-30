import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { toast } from '@/components/ui/use-toast';
import { invalidateMcpFanout } from '@/hooks/mcpFanout';
import { invalidateSkillFanout } from '@/hooks/useSkills';
import { queryKeys } from '@/lib/queryKeys';
import {
  formatApiErrorDetail,
  saveWorkspaceSelection,
  type SelectionKind,
  type WorkspaceSelection,
} from '@/pages/ChatAgent/utils/api';

const LIST = {
  builtin: queryKeys.mcp.builtins(),
  server: queryKeys.mcp.catalog(),
  skill: queryKeys.skills.list(true, null, true),
} as const;

/**
 * Saves the workspaces one connector or skill is on in, then reads its list
 * again before answering: the page compares its draft against that list, so
 * one that could not be read keeps the draft on the page rather than showing
 * the old choice as saved.
 */
export function useSaveReach(kind: SelectionKind, name: string) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const [saving, setSaving] = useState(false);

  async function save(change: WorkspaceSelection): Promise<boolean> {
    setSaving(true);
    let title = t('plugins:reach.saveFailed');
    try {
      try {
        await saveWorkspaceSelection(kind, name, change);
      } catch (error) {
        // A workspace deleted elsewhere refuses the choice until it leaves the list.
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.lists() });
        throw error;
      } finally {
        if (kind === 'skill') invalidateSkillFanout(queryClient);
        else invalidateMcpFanout(queryClient);
      }
      title = t('plugins:reach.notReread');
      // Joins the read the invalidation started rather than sending a second.
      await queryClient.refetchQueries(
        { queryKey: LIST[kind], exact: true, type: 'active' },
        { cancelRefetch: false, throwOnError: true },
      );
      // A read held back while offline settles as if it had been made.
      if (queryClient.getQueryState(LIST[kind])?.fetchStatus === 'paused') {
        toast({ variant: 'destructive', title });
        return false;
      }
      return true;
    } catch (error) {
      toast({ variant: 'destructive', title, description: formatApiErrorDetail(error, t) });
      return false;
    } finally {
      setSaving(false);
    }
  }

  return { saving, save };
}
