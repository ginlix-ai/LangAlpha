import { useTranslation } from 'react-i18next';
import { Mail } from 'lucide-react';
import { BotAvatar } from '../bots/BotAvatar';
import { RunPart, RunStatus } from '../messageList/runCard';
import type { ToolCallProcessRecord } from '../messageList/types';
import { AgentMessageHead } from './AgentMessageFold';
import { hasMessagePlace } from './messageBot';
import { MessagePlace } from './MessagePlace';
import { useMessageView } from './useMessageView';

/**
 * A message this thread's agent sent another's (`message_agent`), on one line:
 * who it went to, then how it stands and where that thread is, then the way
 * into that thread. Agents write long messages, so the text is not here: the
 * row opens it in the side panel (`onOpenDetail`, as every tool row does), and
 * Open goes to the thread it went to. A share draws the row without Open.
 * A message to a bot leads with the bot's face and names it by its handle.
 *
 * A sent message that closed the report-back of the work this thread was
 * handed says so, once the server has settled it after the turn.
 */
export function AgentMessageSlip({ proc, readOnly = false, isStreaming = false, onOpenDetail }: {
  proc: ToolCallProcessRecord;
  readOnly?: boolean;
  /** The turn it was sent in is still running. */
  isStreaming?: boolean;
  /** Shows the whole message in the panel; the row is not a button without it. */
  onOpenDetail?: () => void;
}) {
  const { t } = useTranslation();
  const { call, bot, title, words, look, onOpen } = useMessageView(proc, readOnly, !isStreaming);
  const hasPlace = hasMessagePlace(call, bot);
  return (
    <AgentMessageHead
      testId="agent-message-slip"
      state={call.status}
      lead={bot ? <BotAvatar name={bot.name} look={bot.look} size={20} /> : <Mail className="h-[14px] w-[14px]" />}
      label={t('chatView:chat.messageSlip.to', { title })}
      title={title}
      press={onOpenDetail}
      meta={(
        <>
          <span className="flex shrink-0 items-center"><RunStatus glyph={look.glyph} danger={look.danger} words={words} /></span>
          {hasPlace && <span className="flex min-w-0 items-center gap-1.5"><RunPart><MessagePlace call={call} bot={bot} /></RunPart></span>}
        </>
      )}
      onOpenThread={onOpen}
    />
  );
}
