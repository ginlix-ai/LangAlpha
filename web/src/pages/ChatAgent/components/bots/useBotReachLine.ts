import { useTranslation } from 'react-i18next';
import { useWorkspace } from '@/hooks/useWorkspace';
import type { Bot } from '@/types/bots';

/** Where a bot works, in one short line: "All workspaces · hands work to
 *  Semis coverage". Null until the workspace it names has a name to show. */
export function useBotReachLine(bot: Bot | undefined): string | null {
  const { t } = useTranslation();
  const { data: workspace } = useWorkspace(bot?.workspace_id ?? null);
  if (!bot) return null;
  if (bot.reach === 'workspace') {
    return workspace?.name ? t('bots:reach.inWorkspace', { workspace: workspace.name }) : null;
  }
  if (!bot.workspace_id) return t('bots:reach.all');
  return workspace?.name ? t('bots:reach.allHandsTo', { workspace: workspace.name }) : t('bots:reach.all');
}
