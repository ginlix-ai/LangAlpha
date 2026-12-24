/**
 * What a group chat hands the tabs it opens in its workspace panel. A tab
 * holds only ids and the ask that opened it; the chat holds the people, the
 * bots and the sender, and its messages are read from the cache, as a
 * thread's panel reads its transcript from the chat. A panel with no group
 * chat around it has none, and its group chat tabs draw nothing.
 */
import { createContext } from 'react';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { ThreadPostFile, ThreadPostFileOn } from '@/types/bots';
import type { PostSender } from './postSend';

export interface GroupChatPanelHost {
  threadId: string;
  workspaceId: string;
  me: { user_id: string; name: string | null } | null;
  /** The bots `@` offers in the chat. */
  bots: readonly MentionBot[];
  /** The chat's one sender: every send from a tab goes through it. */
  sender: PostSender;
  /** The panel lies over the chat: on a phone, or with no room beside it. */
  overlay: boolean;
  /** The chat is the view on screen. */
  active: boolean;
  /** The messages whose comments are on screen, in a message's tab or over a
   *  file; the chat stops naming their new comments while they are. */
  onShowing: (postIds: readonly string[]) => void;
  /** Escape in a message's tab: closes it, or the panel where nothing else
   *  is open in it, and gives focus back to the chat. */
  leavePost: (postId: string, closeTab: () => void, onlyTab: boolean) => void;
  /** Opens a message's tab, from a line that names it. */
  openMessage: (postId: string) => void;
  /** Opens a post's file in a tab of its own; with `spot`, at the pin of the place that message is about. */
  openPostFile: (post: ThreadPostFileOn, file: ThreadPostFile, options?: { spot?: string }) => void;
  /** Opens a file of the chat's workspace in the panel, kept in a tab. */
  openWorkspaceFile: (path: string) => void;
  /** Lists the workspace's files again, after a save put one there. */
  refreshFiles: () => void;
  /** Words for the workspace's computer not answering, from a refusal; null for any other. */
  describeAway: (err: unknown) => string | null;
}

export const GroupChatPanelContext = createContext<GroupChatPanelHost | null>(null);
