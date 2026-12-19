/**
 * Another thread's agent's message that a run already going took in, as one
 * line: who sent it and a preview of what it says, with the whole message a
 * click away. Back-to-back ones fold into a single row that opens in place.
 */
import { useTranslation } from 'react-i18next';
import { Merge } from 'lucide-react';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { useMessageActions } from '../messageList/MessageActionsContext';
import type { AgentMessage } from '../messageList/messagePredicates';
import { AgentMessageFold } from './AgentMessageFold';
import { AgentMessageLine } from './AgentMessageLine';
import { plainPreview } from './messageText';
import { agentMessageSender } from './sender';

/** A received message with the id of the row it came in. */
export interface ReceivedMember {
  id: string;
  provenance: AgentMessage;
}

/** One steered message as a line. Clicking it opens the message in the panel,
 *  or open in place where there is no panel (a share); the sender's name leads
 *  to their thread. */
export function ReceivedMessageLine({ provenance, readOnly, stacked }: {
  provenance: AgentMessage;
  readOnly?: boolean;
  /** Inside a fold, whose row already says it was steered. */
  stacked?: boolean;
}) {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const { onOpenAgentMessage } = useMessageActions();
  const { threadId, workspaceId, text, messageId } = provenance;
  const name = agentMessageSender(provenance, t);
  return (
    <AgentMessageLine
      entry={{
        id: messageId,
        icon: stacked ? undefined : 'received',
        who: { name, onOpen: threadId && !readOnly ? () => openThread(threadId, workspaceId) : undefined },
        preview: text ? plainPreview(text) : '',
        onOpen: text && onOpenAgentMessage ? () => onOpenAgentMessage(messageId) : undefined,
        expandable: text && !onOpenAgentMessage ? text : undefined,
        hint: `${name} · ${t('chatView:chat.provenance.steeredHint')}`,
      }}
    />
  );
}

/** Back-to-back steered messages as one row: who sent how many, closed until
 *  clicked, then one line each. */
export function ReceivedMessageRun({ members, readOnly }: {
  members: readonly ReceivedMember[];
  readOnly?: boolean;
}) {
  const { t } = useTranslation();
  const senders = new Set(members.map((m) => agentMessageSender(m.provenance, t)));
  const label = senders.size === 1
    ? t('chatView:chat.provenance.sentMessages', { sender: [...senders][0], count: members.length })
    : t('chatView:chat.provenance.messagesFromAgents', { agents: senders.size, count: members.length });
  return (
    <AgentMessageFold
      compact
      lead={<Merge aria-hidden className="h-3 w-3 shrink-0" />}
      label={label}
      title={`${label} · ${t('chatView:chat.provenance.steeredHint')}`}
    >
      {members.map((member, i) => (
        // The wrapper of the run carries the first message's id, so the others keep theirs here.
        <div key={member.id} data-message-id={i === 0 ? undefined : member.id}>
          <ReceivedMessageLine provenance={member.provenance} readOnly={readOnly} stacked />
        </div>
      ))}
    </AgentMessageFold>
  );
}
