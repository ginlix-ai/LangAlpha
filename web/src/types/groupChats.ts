/**
 * Group chats, as the thread lists give them (`GET /threads?group_chats=true`):
 * a thread of a shared workspace where members write to each other and call
 * their bots, which alone answer.
 */
import type { Thread } from '@/types/api';

/** The newest message in a group chat, cut short, for its row. */
export interface GroupChatLastPost {
  author_kind: 'member' | 'bot';
  /** The member's name, or the bot's. */
  author_name: string | null;
  /** The reader wrote it. */
  mine: boolean;
  text: string;
  created_at: string;
  /** It is a comment under a message, not a message in the chat. */
  comment?: boolean;
  /** Its files' names, the first three, and how many it has. */
  file_names?: string[];
  file_count?: number;
}

export interface GroupChat extends Thread {
  group_chat: true;
  last_post?: GroupChatLastPost | null;
  /** The bots added to it, not those in every chat of the workspace. */
  bot_count?: number;
  /** A message the reader has not read. The row's run fields carry it too:
   *  `latest_run_seq` is its newest message's `seq`, `last_seen_run_seq` the
   *  reader's cursor, and those are what a read moves here. */
  unseen?: boolean;
}

export interface GroupChatsResponse {
  threads: GroupChat[];
  total?: number;
}
