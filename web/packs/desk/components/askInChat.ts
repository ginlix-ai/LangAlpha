import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { toast } from '@/components/ui/use-toast';
import { resolveChatWorkspace } from '@/hooks/useHomeWorkspace';

/**
 * Opens a new thread with `message` sent as its first turn: in the plan's own
 * workspace when it has one, so the agent finds the plan's file and its last
 * grading, else in Home.
 */
export function useAskInChat(): (message: string, workspaceId?: string | null) => Promise<void> {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { t } = useTranslation();
  return async (message, workspaceId) => {
    try {
      const target = workspaceId || (await resolveChatWorkspace(queryClient, 'all'));
      navigate('/chat/t/__default__', { state: { workspaceId: target, initialMessage: message } });
    } catch {
      toast({ variant: 'destructive', title: t('desk:errors.chatUnavailable') });
    }
  };
}
