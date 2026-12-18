/**
 * A message a bot sent elsewhere, as its own chat draws it: its words in the
 * bot's bubble, under a caption naming where they went, which opens the group
 * chat or a chat app delivery's detail. The mirror of a call that came from a
 * group chat (`MentionBox`), so the two sides read as one conversation. A
 * send that went only in part, or may not have, says so in the caption. A
 * group chat post's files sit under its bubble, as the group chat draws them.
 */
import React from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, AtSign, MessageCircle, Paperclip } from 'lucide-react';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { BotReplyBubble } from '../bots/BotReplyBubble';
import { Favicon } from '../Favicon';
import { LINKED } from '../messageList/MessageProvenance';
import { useMessageActions } from '../messageList/MessageActionsContext';
import TextMessageContent from '../TextMessageContent';
import { threadLabel } from '../threadPosts/botMentionWire';
import { PostFiles } from '../threadPosts/PostFiles';
import { DeliveryStatusWord } from './deliveryStatusUi';
import { deliveredFileCount, messagingAppDomain, messagingAppName } from './messageDelivery';
import type { ElsewhereMessage } from './elsewhere';

type ElsewhereGroupPost = Extract<ElsewhereMessage, { to: 'group' }>['post'];

export function SentElsewhere({ sent, onOpenDetail }: {
  sent: ElsewhereMessage;
  /** Opens the send's detail: a delivery's outcome and its files. */
  onOpenDetail?: () => void;
}): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const { onOpenFile } = useMessageActions();

  let icon: React.ReactNode;
  let caption: string;
  let open: (() => void) | undefined;
  let aside: React.ReactNode = null;
  if (sent.to === 'group') {
    const { post } = sent;
    const thread = threadLabel(post) ?? t('bots:threadPost.aThread');
    icon = <AtSign aria-hidden className="h-3 w-3 shrink-0" />;
    caption = post.workspaceName
      ? t('bots:threadPost.sentToThread', { workspace: post.workspaceName, thread })
      : t('bots:threadPost.sentTo', { name: thread });
    open = () => openThread(post.threadId);
  } else {
    const { delivery } = sent;
    const domain = messagingAppDomain(delivery.platform);
    const total = delivery.files.length;
    const gone = deliveredFileCount(delivery.files);
    icon = domain ? <Favicon domain={domain} size={14} /> : <MessageCircle aria-hidden className="h-3 w-3 shrink-0" />;
    caption = t('bots:threadPost.sentTo', { name: messagingAppName(delivery.platform) ?? t('toolArtifact:messageDelivery.message') });
    open = onOpenDetail;
    aside = (
      <>
        {total > 0 && (
          <span className="inline-flex shrink-0 items-center gap-1" data-testid="sent-files" title={t('toolArtifact:messageDelivery.fileCount', { count: total })}>
            <Paperclip aria-hidden className="h-3 w-3" />
            {gone < total ? `${gone}/${total}` : total}
          </span>
        )}
        {delivery.status !== 'sent' && <span className="shrink-0"><DeliveryStatusWord status={delivery.status} /></span>}
      </>
    );
  }

  return (
    <div className="flex min-w-0 flex-col items-start" data-testid="sent-elsewhere">
      <div className="flex max-w-full min-w-0 pb-1.5">
        {/* Shifted the other way from a caption at the end: its icon sits on the bubble's edge. */}
        <button type="button" className={cn(LINKED, '-translate-x-1.5 tap-target [--tap-target-h:28px]')} title={caption} onClick={open}>
          {icon}
          <span className="min-w-0 truncate">{caption}</span>
          {aside}
          <ArrowUpRight aria-hidden className="h-3 w-3 shrink-0" />
        </button>
      </div>
      {sent.text.trim() && (
        <BotReplyBubble>
          <TextMessageContent content={sent.text} isStreaming={false} onOpenFile={onOpenFile} linkHandles />
        </BotReplyBubble>
      )}
      {sent.to === 'group' && <SentFiles post={sent.post} fileNames={sent.fileNames} />}
    </div>
  );
}

/** A group post's files: the post's own, which open as they do there, or
 *  the names the call gave where the post's result lists none. */
function SentFiles({ post, fileNames }: { post: ElsewhereGroupPost; fileNames: string[] }) {
  if (post.files.length) {
    return <PostFiles threadId={post.threadId} postId={post.postId} files={post.files} className="pt-1.5" />;
  }
  if (!fileNames.length) return null;
  return (
    <ul className="flex max-w-full flex-wrap gap-x-3 gap-y-1 pt-1.5 text-xs text-(--color-text-tertiary)" data-testid="sent-file-names">
      {fileNames.map((name, at) => (
        <li key={`${at}:${name}`} className="inline-flex min-w-0 items-center gap-1">
          <Paperclip aria-hidden className="h-3 w-3 shrink-0" />
          <span className="min-w-0 truncate" title={name}>{name}</span>
        </li>
      ))}
    </ul>
  );
}
