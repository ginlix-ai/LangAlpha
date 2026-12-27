/**
 * Workspace bots, as `/api/v1/workspace-bots` serves them: a bot made inside
 * a shared workspace that runs there, on its computer and in its folder, with
 * the workspace's memory. Everyone the workspace reaches has a private chat
 * with it, and each group chat it is called in has a conversation of its own.
 * The workspace's managers and the bot's maker change it. Shaped as a
 * person's bot with its workspace beside it.
 */
import type { Bot, BotSettings, ThreadPostFile } from './bots';

/** The shared workspace a bot lives in. */
export interface BotWorkspace {
  workspace_id: string;
  /** Null when the server has no name for it. */
  name: string | null;
}

/** `thread_id`, `thread_workspace_id` and `conversation` are always null here:
 *  the bot is no single thread. The viewer's own chat with it is on their
 *  bots list row (`Bot.shared`). */
export interface WorkspaceBot extends Bot {
  workspace: BotWorkspace;
  /** The model and effort it runs on; null follows the person's default. */
  llm_model: string | null;
  reasoning_effort: string | null;
  /** The viewer may change it, its memory and its calls: a manager of
   *  its workspace, or its maker while they still reach the workspace. */
  can_edit: boolean;
}

/** The group chat a call was made in. */
export interface WorkspaceBotCallChat {
  thread_id: string;
  title: string | null;
  handle: string | null;
  workspace_id: string;
  workspace_name: string | null;
}

/** `queued` until its work starts; `dropped` when it never will. */
export type WorkspaceBotCallStatus = 'queued' | 'running' | 'answered' | 'failed' | 'dropped';

export interface WorkspaceBotCallAnswer {
  post_id: string;
  number: number;
  created_at: string;
  text: string;
  files: ThreadPostFile[];
}

/** One call to a workspace bot, made in a group chat the viewer reaches. */
export interface WorkspaceBotCall {
  post_id: string;
  number: number;
  created_at: string;
  chat: WorkspaceBotCallChat;
  caller: { user_id: string; name: string | null };
  /** Empty for a call of files alone. */
  text: string;
  files: ThreadPostFile[];
  /** The message whose comments the call was made in; null in the chat itself. */
  parent_post_id: string | null;
  /** The chat is in another workspace than the bot's. */
  outside: boolean;
  status: WorkspaceBotCallStatus;
  /** Oldest first; a call answered in several messages has them all. */
  answers: WorkspaceBotCallAnswer[];
  /** The thread its work ran in; null once started over or never delivered. */
  conversation_id: string | null;
}

/** A page of calls, newest first. */
export interface WorkspaceBotCallsPage {
  calls: WorkspaceBotCall[];
  /** What reads the next older page; null when there is none. */
  next_cursor: string | null;
}

/** The viewer's private chat with a workspace bot, made on first ask. */
export interface WorkspaceBotChat {
  thread_id: string;
  workspace_id: string;
}

/** Where the viewer may make a workspace bot, as the server says. */
export interface WorkspaceBotsMayMake {
  /** The shared workspaces they may make one in. */
  workspace_ids: string[];
}

export interface WorkspaceBotsResponse {
  bots: WorkspaceBot[];
  may_make: WorkspaceBotsMayMake;
}

export interface WorkspaceBotCreate {
  workspace_id: string;
  name: string;
  handle: string;
  /** Required: a workspace bot's description is its editors', never its own. */
  description: string;
  settings?: Omit<BotSettings, 'keeps_description' | 'work_style'>;
  model?: string;
  effort?: string;
}

/** Only the fields sent change; the workspace changes through a move.
 *  `model` and `effort` are what its chats and calls run on, null returning
 *  one to the default. */
export interface WorkspaceBotPatch {
  name?: string;
  handle?: string;
  description?: string;
  settings?: BotSettings;
  model?: string | null;
  effort?: string | null;
}

/** The workspace's memory file, which every turn of the bot carries. */
export interface WorkspaceBotMemory {
  /** The workspace the memory was read from: a save names it, so a bot that
   *  has moved since is refused instead of overwriting another's memory. */
  workspace_id: string;
  /** Empty while no one has written one. */
  content: string;
  modified_at: string | null;
}

/** The most the memory file holds, in bytes (the server's store cap). */
export const WORKSPACE_BOT_MEMORY_MAX_BYTES = 256 * 1024;
