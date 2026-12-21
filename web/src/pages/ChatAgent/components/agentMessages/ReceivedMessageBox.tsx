import React, { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, Bot, Clock } from 'lucide-react';
import { useBots } from '@/hooks/useBots';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import Markdown from '../Markdown';
import { BotAvatar } from '../bots/BotAvatar';
import { CAPTION, LINKED } from '../messageList/MessageProvenance';
import type { AgentMessage } from '../messageList/messagePredicates';
import { RunFoldChevron } from '../messageList/runCard';
import { OpenThreadLink } from './AgentMessageFold';
import { messageSenderOf } from './messageBot';

/**
 * Another thread's agent's message, on the agent's side as everything
 * another agent sends is, folded to a caption naming who sent it: a bot by
 * its name, with its face. The caption opens it in place, as a quiet filled
 * quote with no outline, so it never reads as this thread's own reply, and
 * under it the way to the sender's thread, where someone who has read it
 * would go next. A share drops the text and keeps the caption, with nothing
 * to open.
 */
export function ReceivedMessageBox({ provenance, readOnly, steered }: {
  provenance: AgentMessage;
  readOnly?: boolean;
  /** A turn already running took it in, which the caption's title says. */
  steered?: boolean;
}): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const { threadId, workspaceId, text } = provenance;
  const [open, setOpen] = useState(false);
  const bodyId = useId();
  const { data: bots } = useBots({ read: !readOnly });
  const { bot, name } = messageSenderOf(bots, provenance, t);
  const caption = t('chatView:chat.provenance.sentMessage', { sender: name });
  const title = steered ? `${caption} · ${t('chatView:chat.provenance.steeredHint')}` : caption;
  const Icon = provenance.senderKind === 'automation' ? Clock : Bot;
  const content = (
    <>
      {bot ? <BotAvatar name={bot.name} look={bot.look} size={14} /> : <Icon aria-hidden className="h-3 w-3 shrink-0" />}
      <span className="min-w-0 truncate">{caption}</span>
    </>
  );
  return (
    <div className="flex w-full min-w-0 flex-col items-start">
      <div className={cn('flex min-w-0 max-w-full items-center', open && 'pb-1.5')}>
        {text ? (
          <button
            type="button"
            className={cn(LINKED, 'group/run tap-target [--tap-target-h:28px]')}
            title={title}
            aria-expanded={open}
            aria-controls={bodyId}
            onClick={() => setOpen((v) => !v)}
          >
            {content}
            <RunFoldChevron open={open} />
          </button>
        ) : threadId && !readOnly ? (
          // A message saved without its text still leads to the sender's chat.
          <button type="button" className={cn(LINKED, 'tap-target [--tap-target-h:28px]')} title={title} onClick={() => openThread(threadId, workspaceId)}>
            {content}
            <ArrowUpRight aria-hidden className="h-3 w-3 shrink-0" />
          </button>
        ) : <span className={CAPTION} title={title}>{content}</span>}
      </div>
      {text && open && (
        // Markdown inks each block in the primary color, so the quote sets
        // that color to the secondary one for everything inside it.
        <div
          id={bodyId}
          data-testid="agent-message-text"
          className="max-w-[80%] rounded-[var(--cs-radius-box,0.75rem)] bg-(--color-bg-surface) px-4 py-3 text-(--color-text-secondary) [--color-text-primary:var(--color-text-secondary)] wrap-break-word"
        >
          <Markdown variant="chat" content={text} className="text-base" />
        </div>
      )}
      {text && open && threadId && !readOnly && (
        <OpenThreadLink
          onOpen={() => openThread(threadId, workspaceId)}
          label={bot ? t('chatView:chat.provenance.openBotChat', { name: bot.name }) : t('chatView:chat.provenance.openSenderChat')}
          className="mt-1.5"
        />
      )}
    </div>
  );
}
