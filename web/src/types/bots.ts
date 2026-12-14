/**
 * Bots, as `/api/v1/bots` serves them. A bot is a named colleague with one
 * conversation that keeps going (`thread_id`); the threads it hands deep work
 * to carry its `bot_id` with `bot_role: 'work'`.
 */
import type { Thread } from '@/types/api';

/** Where a bot works: across every workspace, or in one. */
export type BotReach = 'all' | 'workspace';

/** Whether it hands deep work to a thread, works in its own chat, or decides per task. */
export type BotWorkStyle = 'hand_off' | 'in_chat' | 'auto';

/** Whether it talks in messages it sends as it works, or gives one answer a turn. */
export type BotReplyStyle = 'messages' | 'one_answer';

export interface BotSettings {
  work_style?: BotWorkStyle;
  reply_style?: BotReplyStyle;
  /** The description is written, and kept current, from the conversation
   *  rather than by the person. Saving a description without this key turns
   *  it off on the server. */
  keeps_description?: boolean;
}

export interface Bot {
  bot_id: string;
  name: string;
  handle: string;
  /** What it does; also its standing instructions. Empty while a bot that
   *  keeps its own description has not written one yet. */
  description: string;
  reach: BotReach;
  /** For `all`: the workspace it hands work to by default (null lets it pick).
   *  For `workspace`: the one it lives in. */
  workspace_id: string | null;
  settings: BotSettings;
  /** Its conversation; null only while it has none (the server makes it with
   *  the bot, so a row without one is drawn but opens its settings). */
  thread_id: string | null;
  /** The workspace its conversation lives in (Home for `all`). */
  thread_workspace_id: string | null;
  /** Its conversation as the thread lists give a thread: its run state, its
   *  handle, and the model, effort and fast mode it runs on, which are the
   *  bot's (null follows the person's default). No thread list holds it: the
   *  list's read keeps these rows as one (`botsQuery`), where thread patches
   *  reach them, so the app reads it there and not off the bot. Null while it
   *  has none. */
  conversation: Thread | null;
  created_at: string;
  updated_at: string;
}

export interface BotsResponse {
  bots: Bot[];
}

export interface BotNameSuggestion {
  name: string;
  handle: string;
}

/** A kind of name to ask for; none is a mix. */
export type BotNameStyle = 'person' | 'role' | 'playful' | 'mythic';

/** What a request for other names adds to the description. */
export interface BotSuggestMore {
  /** What the person wants in a name, such as a theme or a language. */
  note?: string;
  style?: BotNameStyle | null;
  /** Names already shown, none of which comes back. */
  avoid?: string[];
}

export interface BotSuggestResponse {
  suggestions: BotNameSuggestion[];
  /** The workspace the description points at; null when none fits. */
  workspace_id: string | null;
}

export interface BotCreate {
  /** May be left out (or empty) only with `settings.keeps_description`. */
  description?: string;
  name: string;
  handle: string;
  reach?: BotReach;
  workspace_id?: string | null;
  settings?: BotSettings;
  model?: string;
  effort?: string;
}

/** What a bot's own save takes. Its model and effort are its conversation's,
 *  saved on that thread as its composer saves them. */
export interface BotPatch {
  name?: string;
  handle?: string;
  description?: string;
  workspace_id?: string | null;
  settings?: BotSettings;
}
