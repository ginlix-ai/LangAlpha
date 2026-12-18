/**
 * A route's thread drawn by the view of its kind: a group chat by its own
 * screen, loaded on first use, and any other thread by the chat view. The app's
 * own links say when they open a group chat, which a reload keeps. A thread
 * whose kind nothing says yet draws the chat view at once; the record read
 * meanwhile (`useThreadKind`) swaps in a group chat.
 */
import { lazy, Suspense, useState, type ReactNode } from 'react';
import { useThreadKind } from './hooks/useThreadKind';
import type { GroupChatViewProps } from './components/groupChats/GroupChatView';

const GroupChatView = lazy(() => import('./components/groupChats/GroupChatView'));

export function ThreadViewSwitch({ threadId, openedAsGroupChat = false, chatView, groupChat }: {
  threadId: string;
  openedAsGroupChat?: boolean;
  chatView: ReactNode;
  groupChat: GroupChatViewProps;
}) {
  const { kind } = useThreadKind(threadId);
  // Once a group chat, always: a record read again never makes it a thread.
  const [isGroupChat, setIsGroupChat] = useState(openedAsGroupChat);
  if (!isGroupChat && (kind === 'group_chat' || openedAsGroupChat)) setIsGroupChat(true);
  if (isGroupChat) {
    return (
      <Suspense fallback={null}>
        <GroupChatView {...groupChat} />
      </Suspense>
    );
  }
  return <>{chatView}</>;
}
