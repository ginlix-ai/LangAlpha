import React from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, AtSign } from 'lucide-react';
import type { InlineCardProps } from '../charts/cardReaders';
import '../charts/termCard.css';
import '../charts/termCardStyles.css';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import { SentElsewhere } from '../messaging/SentElsewhere';
import { readSentElsewhere } from '../messaging/elsewhere';
import { readThreadPostArtifact, threadLabel } from './botMentionWire';

/**
 * A bot's `send_message` that posted into a group chat. The bot's own chat
 * draws the message itself (`SentElsewhere`); any other view of it (a fork, a
 * share) a pill naming the group chat, in the shape of a chat-app delivery's,
 * that opens it. Kept when the turn folds, as a delivery is: the message has
 * left this chat.
 */
export function ThreadPostNote({ artifact, toolArgs }: InlineCardProps): React.ReactElement | null {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const { bot } = useBotChatMode();
  const sent = bot ? readSentElsewhere(artifact, toolArgs) : null;
  if (sent) return <SentElsewhere sent={sent} />;
  const note = readThreadPostArtifact(artifact);
  if (!note) return null;
  const label = t('bots:threadPost.postedTo', { thread: threadLabel(note) ?? t('bots:threadPost.aThread') });
  const title = note.workspaceName ? `${label} · ${note.workspaceName}` : label;
  return (
    <button
      type="button"
      data-testid="thread-post-note"
      title={title}
      onClick={() => openThread(note.threadId)}
      className="term-pill inline-flex items-center min-w-0 max-w-full rounded-full border border-(--color-term-edge) hover:border-(--color-term-edge-hover) transition-colors"
    >
      <AtSign aria-hidden className="h-3 w-3 shrink-0" />
      <span className="truncate font-medium">{label}</span>
      <ArrowUpRight aria-hidden className="h-3 w-3 shrink-0" />
    </button>
  );
}
