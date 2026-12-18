/**
 * A call to a bot from a group chat, as the bot's own chat draws it: the
 * person's own message, on their side, under a caption naming the workspace
 * and the group chat, which opens it. Its bubble is outlined where one typed
 * here is filled. It names nobody: only a bot's owner may call it, so it is
 * theirs like every message on this side. The message's files follow its
 * words, read through the group chat's post, which the owner can read.
 */
import React from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, AtSign } from 'lucide-react';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import { CAPTION, LINKED } from '../messageList/MessageProvenance';
import { OverflowCollapse, USER_MESSAGE_COLLAPSE_PX } from '../messageList/OverflowCollapse';
import { SentMessageBody } from '../messageList/SentMessageBody';
import { UserBubble } from '../messageList/UserBubble';
import { threadLabel, type MentionProvenance } from './botMentionWire';
import { PostFiles } from './PostFiles';

export function MentionBox({ provenance, readOnly }: { provenance: MentionProvenance; readOnly?: boolean }): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const { threadId, workspaceId, workspaceName, text, postId, files = [] } = provenance;
  const thread = threadLabel(provenance) ?? t('bots:threadPost.aThread');
  const caption = workspaceName
    ? t('bots:threadPost.mentionFrom', { workspace: workspaceName, thread })
    : t('bots:threadPost.mentionFromThread', { thread });
  const content = (
    <>
      <AtSign aria-hidden className="h-3 w-3 shrink-0" />
      <span className="min-w-0 truncate">{caption}</span>
    </>
  );
  return (
    <div className="ml-auto flex w-fit min-w-0 max-w-[80%] flex-col items-end" data-testid="mention-box">
      <div className="flex min-w-0 max-w-full items-center gap-3 pb-1.5">
        {!readOnly ? (
          <button type="button" className={cn(LINKED, 'tap-target [--tap-target-h:28px]')} title={caption} onClick={() => openThread(threadId, workspaceId)}>
            {content}
            <ArrowUpRight aria-hidden className="h-3 w-3 shrink-0" />
          </button>
        ) : <span className={CAPTION} title={caption}>{content}</span>}
      </div>
      {text && (
        <UserBubble fromElsewhere>
          <OverflowCollapse enabled maxHeight={USER_MESSAGE_COLLAPSE_PX}>
            <SentMessageBody content={text} isStreaming={false} />
          </OverflowCollapse>
        </UserBubble>
      )}
      {files.length > 0 && (
        <PostFiles threadId={threadId} postId={postId} files={files} end openable={!readOnly} className={text ? 'pt-1.5' : undefined} />
      )}
    </div>
  );
}
