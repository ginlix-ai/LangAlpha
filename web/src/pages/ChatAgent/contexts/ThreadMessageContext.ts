import { createContext, useContext } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from '@/components/ui/use-toast';
import { useStableHandler } from '@/hooks/useStableHandler';
import type { useChatMessages } from '../hooks/useChatMessages';
import type { SendOptions } from '../session/types';
import type { RouteLeaveGuard } from './RouteLeaveGuardContext';

type Chat = ReturnType<typeof useChatMessages>;
type ThreadMessage = { workspaceId: string; send: (message: string) => void };

export const ThreadMessageContext = createContext<ThreadMessage | null>(null);

/** A file opened from a sibling workspace has no chat here for its relative path. */
export function useThreadMessage(workspaceId: string | undefined) {
  const chat = useContext(ThreadMessageContext);
  return chat && chat.workspaceId === workspaceId ? chat.send : null;
}

/** Send with this thread's settings without consuming the draft or queued
 * comments. Like any steer, an unread request returns beside the draft. */
export function useThreadMessageAction({
  workspaceId, chat, handleSendMessage, readOptions, leave, reveal,
}: {
  workspaceId: string | null;
  chat: Pick<Chat, 'threadId' | 'isLoadingHistory' | 'pendingInterrupt' | 'isCompacting'>;
  handleSendMessage: Chat['handleSendMessage'];
  readOptions: () => SendOptions;
  leave?: RouteLeaveGuard;
  reveal?: () => void;
}): ThreadMessage | null {
  const { t } = useTranslation();
  const available = workspaceId && !chat.isLoadingHistory && !chat.pendingInterrupt && !chat.isCompacting;
  // A discard prompt may outlive the thread or the right to send into it.
  const deliver = useStableHandler((workspace: string, thread: Chat['threadId'], message: string) => {
    if (!available || workspace !== workspaceId || thread !== chat.threadId) {
      toast({ description: t('chatView:chat.sendInterrupted') });
      return;
    }
    reveal?.();
    void handleSendMessage(message, null, null, readOptions());
  });
  const send = useStableHandler((message: string) => {
    if (!available || !workspaceId) return;
    const thread = chat.threadId;
    const go = () => deliver(workspaceId, thread, message);
    if (leave) leave(go);
    else go();
  });
  return available && workspaceId ? { workspaceId, send } : null;
}
