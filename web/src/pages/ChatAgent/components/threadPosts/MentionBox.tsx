/**
 * A call to a bot from a group chat, as the bot's chat draws it: the
 * caller's message under a caption naming the workspace and the group chat,
 * which opens it. Its bubble is outlined where one typed here is filled.
 * A call names its `caller` whenever that is not the bot's owner: a teammate
 * calling a person's bot, or anyone calling a workspace's bot, whose calls
 * thread everyone in its workspace reads. One by someone other than the reader sits at the start
 * under their picture and name, as another member's messages typed here do;
 * the reader's own, and one naming no caller (the owner's, in their own
 * bot's chat), stays on the reader's side. The message's files follow its
 * words, read through the group chat's post.
 */
import React, { useContext } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUpRight, AtSign } from 'lucide-react';
import { useUser } from '@/hooks/useUser';
import { cn } from '@/lib/utils';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import type { BubbleSender } from '../../session/sharedThread';
import { CAPTION, LINKED } from '../messageList/MessageProvenance';
import { OverflowCollapse, USER_MESSAGE_COLLAPSE_PX } from '../messageList/OverflowCollapse';
import { SentMessageBody } from '../messageList/SentMessageBody';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { UserBubble } from '../messageList/UserBubble';
import { threadLabel, type MentionProvenance } from './botMentionWire';
import { PostFiles } from './PostFiles';

export function MentionBox({ provenance, readOnly }: { provenance: MentionProvenance; readOnly?: boolean }): React.ReactElement {
  const { t } = useTranslation();
  const openThread = useOpenLinkedThread();
  const view = useContext(SharedThreadContext);
  const { user } = useUser();
  const { threadId, workspaceId, workspaceName, text, postId, files = [], caller } = provenance;
  const thread = threadLabel(provenance) ?? t('bots:threadPost.aThread');
  const caption = workspaceName
    ? t('bots:threadPost.mentionFrom', { workspace: workspaceName, thread })
    : t('bots:threadPost.mentionFromThread', { thread });
  // Someone else's call. Without a caller it is the owner's, the reader of
  // their own bot's chat. Until the reader is known, a caller is taken for
  // someone else only where the view (a shared thread's) says who reads.
  const meId = view?.me.userId ?? user?.user_id ?? null;
  const sender: BubbleSender | undefined = caller && meId && caller.userId !== meId
    ? {
      userId: caller.userId,
      name: caller.name ?? view?.names[caller.userId] ?? provenance.senderName ?? null,
      avatarUrl: view?.avatars[caller.userId] ?? null,
      mine: false,
    }
    : undefined;
  const content = (
    <>
      <AtSign aria-hidden className="h-3 w-3 shrink-0" />
      <span className="min-w-0 truncate">{caption}</span>
    </>
  );
  const source = !readOnly ? (
    <button type="button" className={cn(LINKED, 'tap-target [--tap-target-h:28px]')} title={caption} onClick={() => openThread(threadId, workspaceId)}>
      {content}
      <ArrowUpRight aria-hidden className="h-3 w-3 shrink-0" />
    </button>
  ) : <span className={CAPTION} title={caption}>{content}</span>;
  const words = text && (
    <OverflowCollapse enabled maxHeight={USER_MESSAGE_COLLAPSE_PX}>
      <SentMessageBody content={text} isStreaming={false} />
    </OverflowCollapse>
  );
  const postFiles = (className?: string) => files.length > 0 && (
    <PostFiles threadId={threadId} postId={postId} files={files} end={!sender} openable={!readOnly} className={className} />
  );

  if (sender) {
    return (
      <div className="flex w-fit min-w-0 max-w-[80%] flex-col items-start" data-testid="mention-box" data-sender="theirs">
        <UserBubble sender={sender} about={<span className="flex min-w-0">{source}</span>} bare={!text}>
          {words || postFiles()}
        </UserBubble>
        {text && postFiles('pt-1.5')}
      </div>
    );
  }
  return (
    <div className="ml-auto flex w-fit min-w-0 max-w-[80%] flex-col items-end" data-testid="mention-box">
      <div className="flex min-w-0 max-w-full items-center gap-3 pb-1.5">
        {source}
      </div>
      {words && <UserBubble fromElsewhere>{words}</UserBubble>}
      {postFiles(text ? 'pt-1.5' : undefined)}
    </div>
  );
}
