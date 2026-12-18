import type { MentionedFile, SlashCommand } from '@/components/ui/chat-input.types';

/** A file of a draft, as saved: enough to rebuild the File from its bytes and
 *  to name the server's copy, if one was ready. */
export interface DraftFileMeta {
  id: string;
  name: string;
  /** The composer tile's type. */
  type: string;
  /** The File's own type. */
  mime: string;
  size: number;
  lastModified: number;
  attachmentId?: string;
  readyAt?: number;
}

export interface DraftContent {
  text: string;
  mentions: MentionedFile[];
  commands: SlashCommand[];
  files: DraftFileMeta[];
  /** A group chat composer's quote. */
  quote?: DraftPostQuote | null;
}

/** A group chat post a draft quotes: enough to draw it in the composer and to
 *  send it. `whole` sends no words, so the server quotes the whole message. */
export interface DraftPostQuote {
  post_id: string;
  text: string;
  whole: boolean;
  author: {
    kind: 'member' | 'bot';
    user_id: string;
    name: string | null;
    bot_id?: string | null;
    bot_name?: string | null;
    bot_handle?: string | null;
    owner_name?: string | null;
  };
  /** The quoted message's files, when the whole of it is quoted. */
  file_names?: string[];
}
