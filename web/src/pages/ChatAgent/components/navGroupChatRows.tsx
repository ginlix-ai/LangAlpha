/**
 * A shared workspace's group chats in the nav tree, above its threads: the
 * newest few, as many as a workspace shows threads before "Show more", and
 * the rest a press away. Each row is a thread row with the people glyph and
 * its own unread mark.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronsDown, Users } from 'lucide-react';
import { threadStanding } from '@/lib/sharedThreads';
import { cn } from '@/lib/utils';
import type { GroupChat } from '@/types/groupChats';
import { useNavPrefs } from '../utils/navPrefs';
import { useNavTree } from './navTreeKit';
import { ThreadTreeRow, type ThreadTreeRowProps } from './navThreadRow';
import { UnseenMark } from './navRowMarks';
import { useGroupChatUnread } from './groupChats/useGroupChats';

type RowActions = Pick<ThreadTreeRowProps, 'onNavigateThread' | 'onArchiveThread' | 'onRenameThread'> & {
  onDeleteThread?: (wsId: string, threadId: string, title: string, kind?: 'groupChat') => void;
};

export function GroupChatNavRows({ wsId, chats, order, currentThreadId, isMobile, me, canManage, onDeleteThread, ...actions }: RowActions & {
  wsId: string;
  chats: readonly GroupChat[];
  /** The list's row-order signature, for its glide. */
  order: string;
  currentThreadId?: string | null;
  isMobile: boolean;
  me: string | undefined;
  canManage: boolean;
}) {
  const { t } = useTranslation();
  const { kit } = useNavTree();
  const { threadPageSize } = useNavPrefs();
  const [all, setAll] = useState(false);
  // The open chat stays in view, however far down the list it is.
  const cap = Math.max(threadPageSize, 1);
  const openAt = chats.findIndex((c) => c.thread_id === currentThreadId);
  const shown = all ? chats : chats.filter((_, i) => i < cap || i === openAt);
  return (
    <kit.ThreadList>
      {shown.map((chat) => (
        <kit.ThreadItem key={chat.thread_id} order={order}>
          <GroupChatNavRow
            wsId={wsId}
            chat={chat}
            isCurrentThread={chat.thread_id === currentThreadId}
            isMobile={isMobile}
            {...actions}
            onDeleteThread={onDeleteThread && threadStanding(chat.shared, me, canManage).canDelete
              ? (ws, id, title) => onDeleteThread(ws, id, title, 'groupChat')
              : undefined}
          />
        </kit.ThreadItem>
      ))}
      {shown.length < chats.length && (
        <kit.ThreadItem key="more" order={order}>
          <button
            type="button"
            data-nav-key="group-chats-more"
            className="nav-panel-row"
            style={{ paddingLeft: 44 }}
            onClick={(e) => { e.stopPropagation(); setAll(true); }}
          >
            <ChevronsDown className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
            <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('chat.groupChat.showMore', { count: chats.length - shown.length })}
            </span>
          </button>
        </kit.ThreadItem>
      )}
    </kit.ThreadList>
  );
}

const PEOPLE = <Users className="h-3.5 w-3.5" />;

/** A thread row handed the chat without what a group chat does not draw: no
 *  colleague or share mark, handle or pin, and no hover card, since it has
 *  no turns and its own list orders it. */
function GroupChatNavRow({ chat, ...props }: Omit<ThreadTreeRowProps, 'thread' | 'mark' | 'trailing' | 'card'> & { chat: GroupChat }) {
  const { t } = useTranslation();
  const unread = useGroupChatUnread(chat) && !props.isCurrentThread;
  const thread = { ...chat, shared: null, handle: null, is_pinned: false };
  const trailing = unread && (
    // Fades under the row's actions as they come on hover.
    <span className={cn('ml-auto flex h-4 w-4 shrink-0 items-center justify-center', props.onArchiveThread && !props.isMobile && 'transition-opacity group-hover:opacity-0')}>
      <UnseenMark label={t('chat.groupChat.unread')} />
    </span>
  );
  return <ThreadTreeRow {...props} thread={thread} mark={PEOPLE} trailing={trailing} card={false} />;
}
