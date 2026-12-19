import { useTranslation } from 'react-i18next';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { useLinkActions } from '../../contexts/LinkActionsContext';
import { AgentMessageFrame } from './AgentMessageDetail';
import { agentMessageSender } from './sender';
import type { ReceivedMessage } from '../filePanel/useTranscript';

/**
 * The panel body for a message another thread's agent sent this one: who sent
 * it, a way into their thread, then the whole text. The receiving row clips a
 * long message and opens it here.
 */
export function ReceivedMessageDetail({ message }: { message: ReceivedMessage }) {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  // A share's reader cannot open the sharer's threads.
  const readOnly = !useLinkActions().threads;
  const { threadId, workspaceId, text } = message;
  return (
    <AgentMessageFrame
      title={t('chatView:chat.provenance.sentMessage', { sender: agentMessageSender(message, t) })}
      onOpen={threadId && !readOnly ? () => openThread(threadId, workspaceId) : undefined}
      text={text?.trim() ?? ''}
    />
  );
}
