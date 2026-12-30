import { useCallback, useRef } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { apiErrorDetailMessage } from '@/api/errors';
import { toast } from '@/components/ui/use-toast';
import { useOpenWorkspaceBotChat } from '@/hooks/useWorkspaceBots';
import type { Bot } from '@/types/bots';
import { threadPath } from '../../utils/chatRoutes';

/** Opens a thread in its workspace, as the caller's place opens one. */
type OpenThread = (workspaceId: string, threadId: string) => void;

/**
 * Opens the viewer's chat with a bot: the one it has, or for a workspace bot
 * they have none with yet, the private chat the server makes on this first
 * ask. Resolves false for a person's bot with no chat, which the caller
 * opens the settings of instead.
 */
export function useOpenBotChat(open?: OpenThread): (bot: Pick<Bot, 'bot_id' | 'name' | 'thread_id' | 'thread_workspace_id' | 'shared'>) => boolean {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { mutateAsync } = useOpenWorkspaceBotChat();
  const asking = useRef<string | null>(null);
  return useCallback((bot) => {
    const go: OpenThread = open
      ?? ((workspaceId, threadId) => navigate(threadPath(threadId), { state: { workspaceId } }));
    if (bot.thread_id && bot.thread_workspace_id) {
      go(bot.thread_workspace_id, bot.thread_id);
      return true;
    }
    if (!bot.shared) return false;
    // A second click while the first is out waits on that one.
    if (asking.current === bot.bot_id) return true;
    asking.current = bot.bot_id;
    mutateAsync(bot.bot_id).then(
      (chat) => go(chat.workspace_id, chat.thread_id),
      (error: unknown) => toast({
        variant: 'destructive',
        title: t('nav.bots.openFailed', { name: bot.name }),
        description: apiErrorDetailMessage(error, t) || undefined,
      }),
    ).finally(() => {
      if (asking.current === bot.bot_id) asking.current = null;
    });
    return true;
  }, [open, mutateAsync, navigate, t]);
}
