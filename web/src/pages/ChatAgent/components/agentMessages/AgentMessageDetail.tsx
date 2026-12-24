import { useTranslation } from 'react-i18next';
import { ArrowUpRight, Mail } from 'lucide-react';
import { BotAvatar } from '../bots/BotAvatar';
import Markdown from '../Markdown';
import { useLinkActions } from '../../contexts/LinkActionsContext';
import { RunPart, RunStatus } from '../messageList/runCard';
import type { ToolCallProcessRecord } from '../messageList/types';
import { hasMessagePlace } from './messageBot';
import { MessagePlace } from './MessagePlace';
import { useMessageView } from './useMessageView';

/**
 * The panel body for a `message_agent` call this thread sent: a header (who
 * it went to, with the bot's face when a bot's conversation; how it stands
 * and where; a way into that thread), then the whole message. While the call
 * still writes its arguments, the text shows as far as it has arrived.
 */
export function AgentMessageDetail({ proc }: { proc: ToolCallProcessRecord }) {
  const { t } = useTranslation();
  // A share's reader cannot open the sharer's threads.
  const readOnly = !useLinkActions().threads;
  const { call, bot, title, words, look, onOpen } = useMessageView(proc, readOnly, !proc.isInProgress);
  const text = call.text.trim();

  return (
    <div data-testid="agent-message-detail" className="flex min-w-0 flex-col gap-4">
      <header className="flex min-w-0 items-start gap-3">
        {bot
          ? <span className="mt-px flex shrink-0"><BotAvatar name={bot.name} look={bot.look} size={18} /></span>
          : <Mail aria-hidden className="mt-0.5 h-4 w-4 shrink-0 text-(--color-text-primary)" />}
        <div className="min-w-0 flex-1">
          <h2 className="text-[0.9375rem] font-medium leading-[1.3] text-(--color-text-primary) [overflow-wrap:anywhere]">
            {t('chatView:chat.messageSlip.to', { title })}
          </h2>
          <div className="mt-1 flex min-w-0 items-center gap-1.5 text-[0.78125rem] leading-[1.3] text-(--color-text-secondary)">
            <RunStatus glyph={look.glyph} danger={look.danger} words={words} />
            {hasMessagePlace(call, bot) && <RunPart><MessagePlace call={call} bot={bot} /></RunPart>}
          </div>
        </div>
        {onOpen && (
          <button
            type="button"
            onClick={onOpen}
            className="tap-target inline-flex shrink-0 cursor-pointer items-center gap-1 rounded-md border border-(--color-border-default) px-2 py-1 text-xs font-medium text-(--color-text-secondary) outline-hidden transition-colors hover:bg-(--color-bg-hover) hover:text-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring"
          >
            {t('chatView:chat.messageSlip.openConversation')}
            <ArrowUpRight aria-hidden className="h-3 w-3" />
          </button>
        )}
      </header>
      {text && <Markdown variant="chat" content={text} className="select-text text-sm" streaming={!!proc.isInProgress} />}
    </div>
  );
}
