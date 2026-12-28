/**
 * Bots, as `/api/v1/bots` serves them. A bot is a named colleague with one
 * conversation that keeps going (`thread_id`); the threads it hands deep work
 * to carry its `bot_id` with `bot_role: 'work'`.
 */
import type { RuleSetter, Thread } from '@/types/api';
import type { ArtifactCommentAnchor } from '@/types/artifacts';

/** Where a bot works: across every workspace, or in one. */
export type BotReach = 'all' | 'workspace';

/** Whether it hands deep work to a thread, works in its own chat, or decides per task. */
export type BotWorkStyle = 'hand_off' | 'in_chat' | 'auto';

/** Whether it talks in messages it sends as it works, or gives one answer a turn. */
export type BotReplyStyle = 'messages' | 'one_answer';

/** How its replies read; none adds no tone line. Kept equal to the server's
 *  `BotTone` (`tests/unit/server/models/test_bot_lists_match_web.py`). */
export const BOT_TONES = ['brief', 'warm', 'formal'] as const;
export type BotTone = (typeof BOT_TONES)[number];

/**
 * A bot's look as the server stores and sends it. Unknown on purpose: it may
 * be older or newer than this build, so `readLook` (`components/botCharacter`)
 * is the only way to a look the app can draw.
 */
export type StoredBotLook = unknown;

/** A switch beside the tool words: `connectors`, or one a pack's profile
 *  lists (`BotProfileOption.switches`). */
export type BotToolSwitch = string;

/**
 * What the bot's own agent may not use, a ceiling its subagents never
 * exceed. Absent or null is every tool on. A name its profile does not have
 * is kept and does nothing, so a word turned off under one profile is off
 * again when the bot goes back to it.
 */
export interface BotTools {
  words_off?: string[] | null;
  switches_off?: BotToolSwitch[] | null;
}

/** Each key of the look, profile, tone and tools saved as null goes back to
 *  its default; a save replaces a key's whole value. */
export interface BotSettings {
  work_style?: BotWorkStyle;
  reply_style?: BotReplyStyle;
  /** The description is written, and kept current, from the conversation
   *  rather than by the person. Saving a description without this key turns
   *  it off on the server. */
  keeps_description?: boolean;
  /** None: the app draws a look from the name. A client saves a character
   *  (or null); a photo comes from the avatar upload. */
  avatar?: StoredBotLook;
  /** A profile name from `GET /bots/options`; none is the deployment's default. */
  profile?: string | null;
  tone?: BotTone | null;
  tools?: BotTools | null;
}

/** One profile a bot can be built from, with the tool words and switches
 *  its Tools section offers. */
export interface BotProfileOption {
  name: string;
  tool_words: string[];
  switches: BotToolSwitch[];
}

/** What a bot can be set to on this server (`GET /bots/options`). */
export interface BotOptions {
  /** Never empty: `general` at least. */
  profiles: BotProfileOption[];
  /** The profile a bot with none runs under; one of `profiles`. */
  default_profile: string;
  /** Whether a photo can be stored. */
  photo_upload: boolean;
  /** The largest photo the server takes, in bytes. */
  photo_max_bytes: number;
  /** The image types it takes (checked again by their bytes). */
  photo_types: string[];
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
  /** The shared workspaces it sits in, one entry each, where its owner can
   *  call it. A workspace whose managers do not let members bring bots is
   *  left out while that holds. Absent from a server without the feature. */
  seats?: BotSeat[];
  /** The last words of its chat, for its sidebar row; null before any, and
   *  absent from a server that does not say. */
  last_message?: BotLastMessage | null;
  /** Its latest run has settled and its words are not in `last_message` yet;
   *  they are written just after. Absent from a server that does not say. */
  last_message_pending?: boolean;
  /** A bot of a shared workspace the person reaches, listed with their own.
   *  `thread_id`, `conversation` and `last_message` are then the person's
   *  private chat with it, which only they read and which runs on their
   *  credits; all absent while they have none yet
   *  (`POST /workspace-bots/{id}/chat` makes it). It has no seats or
   *  handed-off threads of the person's. Null, or absent from an older
   *  server, for the person's own bot. */
  shared?: BotShared | null;
  created_at: string;
  updated_at: string;
}

/** The shared workspace a workspace bot in the person's list lives in, and
 *  whether they may change it. */
export interface BotShared {
  workspace_id: string;
  /** Null when the server has no name for it. */
  workspace_name: string | null;
  /** A manager of its workspace, or the person who made it. */
  may_edit: boolean;
}

/** The last words of a bot's chat: its reply in the latest turn that has
 *  words, else what its person sent in it, or its latest answer in a group
 *  chat when that is newer, as one line of plain text. */
export interface BotLastMessage {
  author: 'bot' | 'user';
  text: string;
  /** When that turn was sent, or that answer posted. */
  at: string;
}

/** Where a bot sits in a shared workspace: the whole workspace, or only the
 *  chats its seat lists. */
export type SeatPlace = 'workspace' | 'chats';

/** One chat (a shared thread) a bot was added to on its own. */
export interface BotSeatChat {
  thread_id: string;
  title: string | null;
  added_at: string;
}

/** A shared workspace a bot sits in. */
export interface BotSeat {
  workspace_id: string;
  workspace_name: string;
  added_at: string;
  place: SeatPlace;
  /** For `chats`, the chats it is in; empty for `workspace`. */
  chats: BotSeatChat[];
}

/** Whose a bot is: a person's, or a shared workspace's
 *  (`types/workspaceBots.ts`), which everyone the workspace reaches may call. */
export type BotOwnerKind = 'person' | 'workspace';

/** A workspace's bot: its owner is a workspace, not a person, and every call
 *  runs on its caller's account. */
export const isWorkspaceBotKind = (kind: BotOwnerKind | null | undefined): kind is 'workspace' =>
  kind === 'workspace';

/** Why a workspace bot cannot be called in this chat: its workspace keeps its
 *  work inside or takes no calls from outside, this chat's workspace keeps
 *  members' bots out, or the caller does not reach the bot's workspace. */
export type BotUnavailable = 'kept_inside' | 'outside_calls_off' | 'members_bots_off' | 'not_for_you';

/** The shared workspace a workspace bot lives in, as seats and posts name it. */
export interface HomeWorkspace {
  workspace_id: string;
  name: string;
}

/** A bot in a shared workspace, as its members see it
 *  (`GET /shared-workspaces/{id}/bots`). */
export interface SeatedBot {
  bot_id: string;
  name: string;
  handle: string;
  /** For a workspace's bot, `user_id` is the account that holds the
   *  workspace, no member's, and `name` the workspace's. */
  owner: { user_id: string; name: string | null };
  /** Absent from an older server, which seats only people's bots. A
   *  workspace's bot sits nowhere: it is callable in every chat of its own
   *  workspace, and in another's where `unavailable` is null. */
  kind?: BotOwnerKind;
  /** For a workspace's bot, the workspace it lives in. */
  home_workspace?: HomeWorkspace | null;
  /** The caller owns it, so the caller may call it. */
  mine: boolean;
  /** The caller may call it: theirs, one whose owner lets others call it, or
   *  a workspace's bot this chat may reach. Absent from an older server,
   *  where only the owner may. */
  callable?: boolean;
  /** For a workspace's bot that is not callable here, why. */
  unavailable?: BotUnavailable | null;
  /** For another person's bot that is not callable, who set the rule that
   *  closes it; null when its owner does. Absent from an older server. */
  denied_by?: RuleSetter | null;
  added_at: string;
  place: SeatPlace;
  /** The chats it is in for `chats`; 0 for `workspace`. */
  chat_count: number;
  /** Its look as its owner set it, the same for every viewer; null draws
   *  one from the name. Absent from an older server. */
  avatar?: StoredBotLook;
}

export interface SeatedBotsResponse {
  /** The workspace lets members bring their bots. While it does not, `bots`
   *  is empty. */
  member_bots: boolean;
  bots: SeatedBot[];
}

/** Who wrote a post: a member, or a bot answering as its owner's. */
export interface ThreadPostAuthor {
  kind: 'member' | 'bot';
  /** The member, or the bot's owner. */
  user_id: string;
  /** The member's name; for a bot, its owner's when the server gives none apart. */
  name: string | null;
  bot_id?: string | null;
  bot_name?: string | null;
  bot_handle?: string | null;
  /** For a bot's post, the bot's look now; null draws one from its name
   *  (as for a deleted bot). */
  bot_avatar?: StoredBotLook;
  /** For a bot's post, its owner's name: a person's, or the workspace's. */
  owner_name?: string | null;
  /** For a bot's post, whose bot it is; null for a member's post and once
   *  the bot is deleted. */
  owner_kind?: BotOwnerKind | null;
  /** For a workspace's bot's post, the workspace it lives in. */
  home_workspace?: HomeWorkspace | null;
}

/** A bot a member's post calls, named as it is now. `owner` is absent from an
 *  older server. */
export interface ThreadPostBot {
  bot_id: string;
  name: string;
  handle: string;
  /** For a workspace's bot (`kind`), `name` is the workspace's and
   *  `user_id` the account that holds it. */
  owner?: { user_id: string; name: string | null; kind?: BotOwnerKind; home_workspace?: HomeWorkspace | null } | null;
  /** Its look as its owner set it; null draws one from the name. */
  avatar?: StoredBotLook;
}

/**
 * A message in a group chat: a member's, which may call some of their bots,
 * or a bot's answer. None starts a turn; only a called bot answers, each on
 * its own.
 */
export interface ThreadPost {
  post_id: string;
  thread_id: string;
  author: ThreadPostAuthor;
  text: string;
  /** The bots a member's post calls, in the order it names them; a deleted
   *  one is left out. Empty for a post that calls none. An older server sends
   *  `to_bot` alone, which the reads turn into this (`withCalledBots`). */
  to_bots: ThreadPostBot[];
  /** The first bot called, beside `to_bots` for one release; never read
   *  past the API's edge. */
  to_bot?: ThreadPostBot | null;
  created_at: string;
  /** Rises with every message; a reader's cursor is in the same order. */
  seq?: number;
  /** The message a comment sits under; null on a message in the chat. */
  parent_id?: string | null;
  /** What it quotes, from the same place: the whole message or words of it. */
  quote?: ThreadPostQuote | null;
  /** On a message in the chat with comments under it; null without. */
  comments?: ThreadPostComments | null;
  /** Its files, in the order attached; empty for none. */
  files?: ThreadPostFile[];
  /** On a message about a place in a file, and on each comment under it;
   *  null for any other post, and absent from an older server. */
  spot?: ThreadPostSpot | null;
  /** Set from the feed event only: the request key it was sent under, so the
   *  sender's stand-in can give way to it before the send's answer comes.
   *  Never on a post read from a list. */
  request_key?: string;
}

/** Why a call's turn did not run, as its admission said it (out of
 *  credits, say): `message` is the server's, for the caller. */
export interface ThreadPostCallRefusal {
  type: string;
  message: string;
}

/** A call in a group chat its bot has yet to finish with. A post that calls
 *  several bots has one call for each. */
export interface ThreadPostCall {
  post_id: string;
  /** The message whose comments it is answered in; null for the chat itself. */
  answered_in: string | null;
  bot: ThreadPostBot;
  /** `waiting`: the bot waits on its owner, in its own chat. `refused`: a
   *  call to a workspace's bot that the caller's own account
   *  could not run, over, and listed to that caller alone, after the open
   *  ones; no event says so, the next read of the list does. */
  state: 'working' | 'waiting' | 'refused';
  since: string;
  /** With `refused`: why. */
  refusal?: ThreadPostCallRefusal | null;
}

/** The post a file is on, as much of it as opening the file takes. */
export type ThreadPostFileOn = Pick<ThreadPost, 'post_id' | 'parent_id' | 'author' | 'created_at'>;

/**
 * A place in a file that a message is about. `root_post_id` is that message,
 * its comments naming it too. `label` and `quote` are the server's words for
 * the place; `anchor` comes on the message only, null on a comment.
 */
export interface ThreadPostSpot {
  root_post_id: string;
  /** Null once the file is gone, as is the post it was on. */
  file: ThreadPostFile | null;
  file_on: ThreadPostFileOn | null;
  label: string | null;
  quote: string | null;
  anchor: ArtifactCommentAnchor | null;
}

/** A file on a post. It lives as long as its post; its bytes are read through
 *  a short-lived link (`/posts/{post_id}/files/{file_id}/link`). */
export interface ThreadPostFile {
  /** The upload's attachment id, which the post took over. */
  file_id: string;
  name: string;
  mime_type: string;
  size: number;
  /** Where it was put in the shared workspace's folder; none until then, which
   *  waits for the workspace to run. */
  workspace_path?: string | null;
}

/** Where a post's file is read: a signed store URL, or null where the server
 *  holds the bytes itself and serves them from `/content`. */
export interface ThreadPostFileLink {
  url: string | null;
  expires_at: string | null;
}

/** A quote as a post carries it. `whole` text is cut short by the server;
 *  `post_id` and `author` are null only once the original is gone. */
export interface ThreadPostQuote {
  post_id: string | null;
  author: ThreadPostAuthor | null;
  text: string;
  whole: boolean;
  /** The original's files when the whole of it is quoted; a message of files
   *  alone quotes with empty `text`. */
  file_names?: string[];
}

/** The line under a message with comments: how many, the newest, and up to
 *  three of the people (and bots) who wrote them, most recent first. */
export interface ThreadPostComments {
  count: number;
  last_at: string;
  last_post_id: string;
  last_seq: number;
  people: ThreadPostAuthor[];
}

/** A message with comments by others past the reader's cursor. */
export interface UnseenComments {
  post_id: string;
  count: number;
  first_seq: number;
}

/** A page of a group chat's posts (`GET /threads/{id}/posts`), oldest first
 *  within it: the newest page first, then each older one `before` the oldest read. */
export interface ThreadPostsResponse {
  posts: ThreadPost[];
  /** Older posts are left to read. */
  has_more?: boolean;
  /** On the newest page only: messages with comments the reader has not seen,
   *  oldest first. */
  unseen_comments?: UnseenComments[];
}

/** A message's comments (`GET /threads/{id}/posts/{post_id}/comments`), paged
 *  as the chat's messages are, with the message itself. */
export interface ThreadCommentsResponse {
  post: ThreadPost;
  posts: ThreadPost[];
  has_more?: boolean;
}

export interface ThreadPostCreate {
  text: string;
  /** The bot it calls when it calls one, which every server takes. */
  bot_id?: string;
  /** The bots it calls when it calls two or more, at most `CALLS_MAX`. */
  bot_ids?: string[];
  /** With `bot_id` or `bot_ids`: puts each of them in this chat with the post, where no seat of it covers the chat. */
  join_bot?: boolean;
  request_key?: string;
  /** A comment, under this message. */
  parent_id?: string | null;
  /** Quotes a post of the same place: words of it, or with no `text` the whole. */
  quote?: { post_id: string; text?: string | null } | null;
  /** Ready uploads the post takes over, at most 10; `text` may be blank with them. */
  attachment_ids?: string[];
  /** A place in a file of the chat the message is about; top level only. */
  spot?: { file_id: string; anchor: ArtifactCommentAnchor } | null;
  /** A message on a workspace file, which the server copies onto it; top level only. */
  workspace_file?: { path: string; anchor?: ArtifactCommentAnchor | null } | null;
}

/** Every post of every spot chain on one file (`…/files/{file_id}/spots`), oldest first. */
export interface ThreadPostFileSpotsResponse {
  posts: ThreadPost[];
}

/** Where a post's file was saved in the workspace's folder (`…/files/{file_id}/save`). */
export interface ThreadPostFileSaved {
  path: string;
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
