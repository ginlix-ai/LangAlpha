import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { toast } from '@/components/ui/use-toast';
import { resolveChatWorkspace } from '@/hooks/useHomeWorkspace';

/**
 * Opens a new thread in Home with `message` sent as its first turn, the way
 * a send from Home does, so follow-up questions about a call go to the agent
 * that has the call tools.
 */
export function useAskInChat(): (message: string) => Promise<void> {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { t } = useTranslation();
  return async (message: string) => {
    try {
      const workspaceId = await resolveChatWorkspace(queryClient, 'all');
      navigate('/chat/t/__default__', { state: { workspaceId, initialMessage: message } });
    } catch {
      toast({ variant: 'destructive', title: t('calls:common.chatUnavailable') });
    }
  };
}
