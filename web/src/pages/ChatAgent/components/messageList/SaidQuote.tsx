/**
 * The quote over a bot's message in its own conversation. The person's own
 * message reads "You" (a bot's chat is its owner's alone) and the bot's by
 * its name; outside a bot's chat (a share, a fork) it names no one. Pressing
 * it goes to the original where the host can jump there.
 */
import React from 'react';
import { useTranslation } from 'react-i18next';
import { flattenMarkdown } from '@/lib/plainLine';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import type { ConversationQuote } from '@/types/chat';
import { QuoteLine } from '../quoteLine/QuoteLine';
import { useMessageActions } from './MessageActionsContext';

export function SaidQuote({ quote }: { quote: ConversationQuote }): React.ReactElement {
  const { t } = useTranslation();
  const { name: botName } = useBotChatMode();
  const { onOpenQuoted } = useMessageActions();
  const byBot = quote.author === 'bot';
  const name = botName === null ? null : byBot ? botName : t('bots:groupChat.you');
  return (
    <QuoteLine
      name={name}
      ownBot={byBot}
      spoken={byBot && name !== null ? `${name}, ${t('bots:threadPost.yourBot')}` : undefined}
      text={flattenMarkdown(quote.text)}
      onOpen={onOpenQuoted ? () => onOpenQuoted(quote) : undefined}
    />
  );
}
