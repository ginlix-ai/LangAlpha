/**
 * Back-to-back messages of other threads' agents that a run already going
 * took in, as a single row that opens in place to each message, folded to its
 * caption as a received message always is.
 */
import { useTranslation } from 'react-i18next';
import { Merge } from 'lucide-react';
import type { AgentMessage } from '../messageList/messagePredicates';
import { AgentMessageFold } from './AgentMessageFold';
import { useBots } from '@/hooks/useBots';
import { messageSenderOf } from './messageBot';
import { ReceivedMessageBox } from './ReceivedMessageBox';

/** A received message with the id of the row it came in. */
export interface ReceivedMember {
  id: string;
  provenance: AgentMessage;
}

/** Back-to-back steered messages as one row: who sent how many, closed until
 *  clicked, then each message under its own caption. */
export function ReceivedMessageRun({ members, readOnly }: {
  members: readonly ReceivedMember[];
  readOnly?: boolean;
}) {
  const { t } = useTranslation();
  const { data: bots } = useBots({ read: !readOnly });
  const senders = new Set(members.map(({ provenance }) => messageSenderOf(bots, provenance, t).name));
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
          <ReceivedMessageBox provenance={member.provenance} readOnly={readOnly} />
        </div>
      ))}
    </AgentMessageFold>
  );
}
