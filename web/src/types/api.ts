/** Core API types — User, Workspace, Thread, and response wrappers */

import type { CommandFailureReason, CommandTool } from './commands';
import type { ComputerAllowance, ComputerRunningCost } from './computers';
import type { ArtifactCommentSendFields, ShareAudience } from './artifacts';
import type { SharedThreadInfo } from './sharedWorkspaces';
import type { ThreadPostFile } from './bots';
import type { PackCommandReport, PackRequestContext } from '@/packs/wire';

/** How fast a turn runs, and so what it costs: Flex waits for spare capacity
 *  and is cheaper, Fast jumps the queue and is dearer. */
export type Speed = 'flex' | 'standard' | 'fast';

// --- User ---

export interface User {
  user_id: string;
  email: string;
  name?: string | null;
  avatar_url?: string | null;
  timezone?: string | null;
  locale?: string | null;
  has_api_key?: boolean;
  has_oauth_token?: boolean;
  /** The deployment's own key runs its default model (self-hosted with keys in its config). */
  deployment_serves?: boolean;
  access_tier?: number;
  plan_display_name?: string | null;
  /** Completed the personalization flow (i.e. configured a BYOK key). */
  personalization_completed?: boolean;
  /** Completed the legacy first-run onboarding flow. */
  onboarding_completed?: boolean;
  /** The organization the account belongs to; null or absent for none. Only
   *  `suspended` is set when the server knows the suspension and not yet
   *  which organization it is. */
  organization?: AccountOrganization | null;
  /** What the account may do. Absent from a server that predates rules, which
   *  restricts nothing; null when the account's rules cannot be read right
   *  now, which is not "no rules": the server refuses turns until they can. */
  policy?: AccountPolicy | null;
  /** Where the user chose to work, asked once by the desktop app's first run; null when never asked. */
  computer_choice?: ComputerChoice | null;
  created_at?: string;
  updated_at?: string;
  [key: string]: unknown;
}

export interface AccountOrganization {
  id: string | null;
  name: string | null;
  suspended?: boolean;
  /** The account's teams in the organization; absent from a server that
   *  sends none. */
  teams?: AccountTeam[];
}

/** A team of the account's organization it is in, with its role there. */
export interface AccountTeam {
  id: string;
  name: string;
  role: 'admin' | 'member';
}

/** Who set a rule: the organization the account belongs to, or the
 *  deployment the app runs on. */
export type RuleSetter = 'organization' | 'deployment';

export interface AccountPolicy {
  /** The models a turn may run, in the order the server picks a default
   *  from; null allows any. */
  models: { allowed: string[] | null };
  own_model_access: { api_keys: boolean; subscriptions: boolean };
  public_links: boolean;
  trading: boolean;
  own_machines: boolean;
  user_connectors: boolean;
  /** Each restricted rule (`models.allowed`, `own_model_access.api_keys`,
   *  `public_links`, ...) and who set it. A rule that restricts nothing is
   *  not listed. */
  set_by: Record<string, RuleSetter>;
}
/**
 * `own_machine` keeps a cloud computer from being built for a user with no
 * computer Home can live on; `cloud` keeps the default.
 */
export type ComputerChoice = 'own_machine' | 'cloud';

export interface UserPreferences {
  [key: string]: unknown;
}

// --- Trading permission ---

/** The two levels that let a live or staged order skip the approval gate, and
 *  so the two the server takes only with the signed agreement. */
export type AgreementLevel = 'plan_first' | 'autonomous';

/** How far the agent may go with orders at the user's brokerages, least first.
 *  What each one means to the app is `TRADING_LEVEL_INFO`. */
export type TradingLevel = 'no_trading' | 'approve_each' | AgreementLevel;

/**
 * The level in force, read from its own endpoint rather than from preferences:
 * the agent can write preferences, and must never be able to write this.
 * `agreement_version` is the version the server currently accepts. It is
 * never sent back: opting in sends the version of the text the client showed
 * (`TRADING_AGREEMENT_VERSION`), and this one only tells the client the two
 * have parted.
 */
export interface TradingPermission {
  /** Real money, instructions staged at a brokerage included. */
  level: TradingLevel;
  /** A brokerage's simulated account. Absent on a backend that predates it,
   *  where paper answers to no level. */
  paper_level?: TradingLevel;
  /** Whether a new order says why, with real money and in a simulated account.
   *  Absent on a backend that keeps no reason. */
  rationale_rule?: OrderRationaleRule;
  paper_rationale_rule?: OrderRationaleRule;
  agreement_version: number;
  agreed_at: string | null;
  updated_at: string | null;
}

/** Whether the agent gives a reason with a new order: never asked, may, or must before it is sent. */
export type OrderRationaleRule = 'off' | 'optional' | 'required';

/** Which money a level speaks for. */
export type TradingMoney = 'live' | 'paper';

/** A live level behind the agreement cannot be written without the version of
 *  the text that was accepted; one that asks before every order carries none,
 *  and neither does a paper one, which risks nothing. */
export type TradingPermissionUpdate =
  | { paper_level: TradingLevel }
  | { rationale_rule: OrderRationaleRule }
  | { paper_rationale_rule: OrderRationaleRule }
  | { level: Exclude<TradingLevel, AgreementLevel> }
  | { level: AgreementLevel; agreement_version: number };

// --- Feature flags ---

/**
 * One feature flag as seen by the current user. `enabled` is the effective
 * value (user override when allowed + set, else the system default);
 * `user_override` is the raw override (null = unset, follows the default).
 * `gate` is the access model — only `opt_in`/`opt_out` accept user overrides.
 */
export interface FeatureState {
  key: string;
  label: string;
  description: string;
  /** The Experiments group it is listed under; the web app names and orders them. */
  category?: FeatureCategory | null;
  /** Still changing: behavior and pricing may move under it. */
  preview?: boolean;
  /** What Experiments shows a user deciding whether to keep it. */
  guide?: FeatureGuide | null;
  enabled: boolean;
  gate: 'none' | 'opt_in' | 'opt_out' | 'plan' | 'grant';
  min_tier: number | null;
  user_override: boolean | null;
  /** Where the user turns it on when not in Experiments: Claude Code's
   *  opt-in is made by connecting it under Model access. */
  home?: 'model_access' | null;
  /** The account's organization decides it, so an override is refused. */
  set_by_organization?: boolean;
  /** Features this one depends on: it is off wherever any of them is. */
  requires?: string[];
}

export type FeatureCategory = 'chat' | 'tools' | 'autonomy' | 'long_threads' | 'dashboard' | 'layout';

export interface FeatureGuide {
  /** Finish "Turn it on if" / "Leave it off if" (or "Keep it on if" / "Turn
   *  it off if" for an opt-out feature), so each starts in lower case. */
  on_if: string;
  off_if: string;
  /** The price at a glance, set beside the default. */
  cost: string | null;
  /** What holds whichever way it is set. */
  good_to_know: string | null;
  /** What switching it loses, shown on the row beside its switch. */
  caution: string | null;
}

// --- Workspace ---

/** Sandbox resource tier. Shown as Small, Medium, Large and Extra Large. */
export type ResourceTier = 'standard' | 'performance' | 'max' | 'xlarge';

export interface Workspace {
  workspace_id: string;
  name: string;
  /** Lifecycle of the workspace's computer. Home reads `'unbound'` until its
   *  first start or turn puts it on one. */
  status?: string;
  /** The user's Home, where the Chief of Staff runs. Never read Home off `status`. */
  is_home: boolean;
  description?: string;
  config?: Record<string, unknown>;
  /** Sandbox resource tier. Absent on Home and legacy rows. */
  resource_tier?: ResourceTier;
  /** Keep the sandbox running (idle auto-stop disabled). Absent on Home and legacy rows. */
  is_always_on?: boolean;
  /**
   * The machine this workspace lives on. Absent on Home before its first start
   * and on rows that predate the split, which is exactly when the
   * per-workspace status channel stays the only source for this row's state.
   */
  computer_id?: string | null;
  /** Folder name under the computer's root: the workspace's address on disk. */
  dir_name?: string | null;
  /** Folders a rename moved this workspace out of, most recent first. Paths in
   *  older turns still name them. */
  previous_dir_names?: string[];
  /** The root of the computer this workspace is on, read with the row so its
   *  paths read from the moment the row does. Null on the row a change answers
   *  with, where the computer list's root stands in. */
  root_dir?: string | null;
  /** Roots of the computers a move took this workspace off, most recent first.
   *  Paths in older turns still start under them. */
  previous_root_dirs?: string[];
  /** The restore from this workspace's file backup did not finish, so the tree
   *  is short some files until the next start retries it. */
  files_restore_incomplete?: boolean;
  /** When the server found this workspace's folder gone from a machine the
   *  user brought and held its backup for the user to choose: restore it, or
   *  keep the folder empty. Set, the backup stops following the folder until
   *  the user answers. */
  files_restore_offered_at?: string | null;
  /** When the last complete backup pass ran; null when unknown. */
  files_backed_up_at?: string | null;
  /** Routine backups failing since `since`, and why; null whenever that is
   *  no news (backups off, a complete pass since, a pass held). Absent from
   *  an older server. */
  files_backup_failing?: WorkspaceBackupFailing | null;
  created_at?: string;
  updated_at?: string;
  /** When the workspace was last used; null until it first is. The `activity`
   *  order reads this, falling back to `updated_at`, which a rename, pin or
   *  reorder also bumps. */
  last_activity_at?: string | null;
  [key: string]: unknown;
}

export interface WorkspacesResponse {
  workspaces: Workspace[];
  total?: number;
}

/** Request body for `POST /api/v1/workspaces`. */
export interface WorkspaceCreate {
  name: string;
  description?: string;
  config?: Record<string, unknown>;
  /** The caller's live computer to put the folder on. Omitted means the primary. */
  computer_id?: string;
}

/** Count-quota status for one elevated capability. `limit === -1` means unlimited. */
export interface WorkspaceCapacity {
  used: number;
  limit: number;
}

/** Why routine backups fail, as the server names it. */
export interface WorkspaceBackupFailing {
  since: string;
  reason: 'result_too_large' | 'unreachable' | 'failed';
}

/**
 * Per-capability workspace quotas (platform mode only). Each field is null when the
 * quota does not apply — OSS mode, the platform is unreachable, or no count reported.
 */
export interface WorkspaceQuota {
  performance: WorkspaceCapacity | null;
  max: WorkspaceCapacity | null;
  /** Absent from an older server, which is read as unknown. */
  xlarge?: WorkspaceCapacity | null;
  always_on: WorkspaceCapacity | null;
  /**
   * Computers the user holds against the plan's cap, stopped ones included.
   * Only computers the deployment runs count; a machine the user brings never
   * does. Absent from an older server, which is read as unknown.
   */
  computers?: WorkspaceCapacity | null;
  /** What running a computer uses of the user's credits; absent where the
   *  server says nothing of it. */
  running_cost?: ComputerRunningCost | null;
  /** Set for a user whose computers are held to totals; their sizes and count
   *  of computers above are then null. */
  allowance?: ComputerAllowance | null;
}

// --- Computer ---

export type * from './computers';

/**
 * Payload of a `file_operation` artifact event. `file_path` is workspace
 * relative, the spelling every path helper classifies; `sandbox_path` is the
 * one the tool was called with, kept for opening the file where it sits.
 */
export interface FileOperationArtifactPayload {
  operation: 'Write' | 'Edit' | string;
  file_path: string;
  sandbox_path?: string;
  line_count?: number;
  content?: string;
  old_string?: string;
  new_string?: string;
  error?: string;
}

export interface ReorderItem {
  workspace_id: string;
  position: number;
}

// --- Thread ---

/** An agent that hands turns to a workspace's thread. `cli` is a computer's
 *  agent through the `la` CLI, and `id` the thread whose command sent it. */
export type DispatchingAgent = 'chief_of_staff' | 'cli';

/**
 * Who initiated a thread, or one turn of it (a query row's metadata carries
 * its own); absent origin (or empty metadata) = user-initiated.
 */
export interface ThreadOrigin {
  type: 'agent' | 'automation' | 'system';
  /** agent → dispatching thread id; automation → automation id */
  id?: string;
  /** automation → its name when the turn was sent. Display only. */
  name?: string;
  /** agent → which agent dispatched it. Absent on rows from before it was recorded. */
  agent?: DispatchingAgent;
}

/** How an analyst's reported run ended. */
export type ReportOutcome = 'completed' | 'error' | 'cancelled';

/**
 * A bot as an agent message names it on the wire, as it was when the message
 * went: on a received message (`sender_bot`) and on a `message_agent` call's
 * artifact (`bot`). Mirrors `MessageBot` in src/server/models/chat.py; read
 * into `AgentMessageBot` by `readMessageBot`.
 */
export interface AgentMessageBotWire {
  bot_id: string;
  name: string;
  handle: string;
}

/**
 * What a report-back turn reports on, stamped on its query row. The turn's own
 * message is written for the model, so history labels the turn from this
 * instead. Shares drop it. Mirrors `ReportSource` in src/server/models/chat.py.
 */
export type ReportSource =
  /** A dispatched analyst's thread reporting back, and its workspace. */
  | {
      kind: 'analyst'; thread_id: string; workspace_id?: string; workspace_name?: string;
      /** How the reported run ended. Absent on reports from before it was kept. */
      outcome?: ReportOutcome;
      /** The run reported on and the interrupted runs it continued, oldest
       *  first, so the run reported on is last. */
      run_ids?: string[];
      /** The hand-off steers those runs took in: empty when they took none,
       *  absent when unknown (a report from before it was kept, or one the
       *  server could not read it for). */
      steer_ids?: string[];
    }
  /** A background subagent task in this thread, finished or failed. */
  | {
      kind: 'task'; task_id: string; display_id: string; description?: string; failed: boolean;
      /** The subagent's role. Absent on reports from before it was kept. */
      subagent_type?: string;
    }
  /** A message another thread's agent sent this one with `message_agent`. */
  | {
      kind: 'agent_message';
      /** The sender's thread. */
      thread_id: string;
      /** The sender's workspace; null for Home. */
      workspace_id?: string | null;
      workspace_name?: string | null;
      sender_kind: AgentMessageSenderKind;
      /** The automation's name when an automation's run sent it. */
      sender_name?: string | null;
      /** The id the sender's slip carries for the same message. */
      message_id: string;
      /** The message as written. Shares drop it. */
      text?: string | null;
      /** The bot whose conversation sent it; absent for any other sender
       *  and on messages from before it was kept. */
      sender_bot?: AgentMessageBotWire | null;
    }
  /** A member of a shared workspace called this bot in one of its threads
   *  (`bots_in_shared_workspaces`): the thread, who called and what they
   *  wrote. Read in one place, `readMentionSource`. */
  | {
      kind: 'mention';
      /** The thread the bot was called in, where its answer goes. */
      thread_id: string;
      thread_handle?: string | null;
      thread_title?: string | null;
      workspace_id?: string | null;
      workspace_name?: string | null;
      /** The member's post that called it. */
      post_id?: string | null;
      /** The member who called it, as the thread names them. */
      sender_name?: string | null;
      /** Who called it, whenever that is not the bot's owner: a teammate
       *  calling a person's bot, or anyone calling a workspace's. Absent for
       *  the owner's own call. */
      caller?: { user_id: string; name?: string | null } | null;
      /** What they wrote, without the bot's handle. */
      text?: string | null;
      /** The post's files, read through that post's file routes. */
      files?: ThreadPostFile[] | null;
    }
  /** An automation saved from this thread that the server switched off. */
  | {
      kind: 'automation_stopped'; automation_id: string; name: string;
      reason: 'max_failures' | 'provider_auth';
      failures?: number | null;
      file_name?: string | null;
    }
  | CommandReportSource;

/** Who sent an agent message: an automation's run, a workspace's analyst, or
 *  the Chief of Staff in Home. */
export type AgentMessageSenderKind = 'automation' | 'workspace' | 'home';

/** A Bash or ExecuteCode call in this thread that ran on in the background
 *  and has now ended. Of the stops, only the user's reports. What it did for
 *  a pack after its hand-off rides the same object (`PackCommandReport`). */
export type CommandReportSource = {
  kind: 'command_report'; command_id: string; tool: CommandTool; description?: string | null;
  status: 'completed' | 'failed' | 'stopped';
  /** Why a failed one failed; `after_turn_limit` is one stopped an hour
   *  after its turn ended, which reads as stopped early. */
  failure_reason?: CommandFailureReason | null;
  /** The call it started from, whose tool card the report opens; null
   *  for a command whose call had no id. */
  tool_call_id?: string | null;
} & PackCommandReport;

/** `metadata.fork` on a thread made from another, as far as the web reads it. */
export interface ThreadForkOrigin {
  /** The source thread. */
  thread_id: string;
  /** Set on a fork that borrows its earlier turns from the threads that hold
   *  them, whose replay draws a divider that names the source; absent on a
   *  fork that copied its whole history. */
  borrow?: {
    /** The first turn the fork holds itself. */
    turn_base: number;
    /** The threads it shows turns from, oldest first. */
    ancestors?: { thread_id: string }[];
  };
}

/** A run of borrowed turns and the thread that holds them. */
export interface ForkSegment {
  thread_id: string;
  /** The first and last turn shown from it, inclusive. */
  first_turn: number;
  through_turn: number;
}

/**
 * What a fork's borrowed history shows: `shown` all of it, `changed` part of
 * it (an original, or a fork of a fork's earlier source, changed or went
 * since), `deleted` and `unavailable` none of the original's (it is gone, or
 * the viewer cannot open it).
 */
export type ForkDividerState = 'shown' | 'changed' | 'deleted' | 'unavailable';

/**
 * The `fork_divider` replay frame: sent once, first on the page holding the
 * fork's first own turn (or the newest page while it has none). The list
 * places it by `turn_base`, not by where it arrived.
 */
export interface ForkDividerEvent {
  event: 'fork_divider';
  /** The thread the fork was made from. */
  source_thread_id: string;
  turn_base: number;
  state: ForkDividerState;
  /** The last borrowed turn shown; null when none is. */
  shown_through: number | null;
  segments: ForkSegment[];
}

export interface ThreadMetadata {
  origin?: ThreadOrigin;
  fork?: ThreadForkOrigin;
  [key: string]: unknown;
}

export interface Thread {
  workspace_id: string;
  thread_id: string;
  title: string | null;
  metadata?: ThreadMetadata;
  /** Pinned threads sort first within their workspace. */
  is_pinned?: boolean;
  /** Archive stamp; null/absent = active. Archived rows only appear when explicitly requested. */
  archived_at?: string | null;
  /** The model this thread runs on; null follows the account default for its mode. */
  llm_model?: string | null;
  /** Whether the agent may hand work to subagents; null (or absent, from an older
   *  server) follows the user's subagents default. */
  subagents_allowed?: boolean | null;
  /** The thread's own reasoning effort; null (or absent, from an older server)
   *  follows Settings for the thread's model. */
  reasoning_effort?: string | null;
  /** The thread's own speed; null (or absent) follows Settings. */
  speed?: Speed | null;
  /** Only on a model change's response: the model the thread was on is
   *  writing out, for the new one, a summary only its provider can read. */
  summary_handoff?: boolean | null;
  /** Only on a model change's response: the model the thread was on is
   *  writing a brief of the thread for the Claude Code model it moved to. */
  brief_handoff?: boolean | null;
  /** Turn count (list responses only). */
  turn_count?: number;
  /** The first message sent in the thread (list responses only), which names an untitled one. */
  first_query_content?: string;
  created_at?: string;
  updated_at?: string;
  // Lifecycle enrichment (present on list responses for threads with runs).
  /** Public status of the latest run: running|stopping|recovering|queued|completed|interrupted|failed|cancelled */
  run_status?: string;
  interrupt_reason?: string | null;
  latest_run_seq?: number;
  latest_run_id?: string | null;
  latest_run_model?: string | null;
  last_seen_run_seq?: number;
  run_started_at?: string | null;
  /** Who started a shared workspace's thread and wrote in it last; absent
   *  on any other thread. */
  shared?: SharedThreadInfo;
  /** The bot the thread belongs to: its conversation, or work it handed off.
   *  Null (or absent, from an older server) on every other thread. */
  bot_id?: string | null;
  bot_role?: ThreadBotRole | null;
  /** A group chat of a shared workspace: its members and their bots write
   *  in it, and the workspace's agent never runs there. Absent from an older
   *  server, which has none. */
  group_chat?: boolean;
  /** For a workspace bot's conversation for one group chat, that chat: calls
   *  made there are its only messages, and nobody types in it. Null on every
   *  other thread; the thread's own record says it, no list does. */
  bot_chat?: BotGroupChat | null;
  /** The thread's handle (`nvda-margins-4821`), which an agent calls it
   *  by. Null where a deployment has handles off, and absent from an older
   *  server. */
  handle?: string | null;
  [key: string]: unknown;
}

/** The group chat a workspace bot's conversation answers. */
export interface BotGroupChat {
  thread_id: string;
  title: string | null;
  workspace_id: string;
  workspace_name: string | null;
}

/** A thread a handle resolves to (`GET /threads/by-handle/{handle}`). */
export interface ThreadHandleHit {
  thread_id: string;
  workspace_id: string;
  handle: string;
  title: string | null;
}

/** A bot's own conversation, or a thread it handed work to. */
export type ThreadBotRole = 'conversation' | 'work';

export interface ThreadsResponse {
  threads: Thread[];
  total: number;
  limit: number;
  offset: number;
}

export interface DeleteThreadResponse {
  success: boolean;
  thread_id: string;
  message: string;
}

/**
 * The backend's public workflow-run status vocabulary — the `status` field of the
 * `/status` and dispatch-liveness responses. Single source of truth for the wire
 * spellings: `idle` = not yet registered; `queued`/`recovering` = registered but
 * no output yet; `stopping` = a live run being cancelled. Consumers that read
 * untrusted wire values still take `unknown` and narrow against these members.
 */
export type WorkflowRunStatus =
  | 'idle'
  | 'queued'
  | 'running'
  | 'stopping'
  | 'recovering'
  | 'completed'
  | 'interrupted'
  | 'failed'
  | 'cancelled';

// --- Thread Sharing ---

export interface ThreadSharePermissions {
  allow_files?: boolean;
  allow_download?: boolean;
  root_path?: string;
  /** Who the link opens to; absent means anyone. */
  audience?: ShareAudience;
}

export interface ThreadShareStatus {
  is_shared: boolean;
  share_token: string;
  share_url: string;
  permissions: ThreadSharePermissions;
  /** The audiences the owner may choose now. Absent from an older server. */
  audiences?: ShareAudience[];
}

// --- Share links (files and apps) ---

export type ShareLinkKind = 'file' | 'app';

interface ShareLinkBase {
  code: string;
  /** The workspace the item lives in. */
  workspace_id: string;
  /** App-relative, `/a/<code>`. */
  url: string;
  title: string | null;
  shared: boolean;
  shared_at: string | null;
  created_at: string;
}

export interface FileShareLink extends ShareLinkBase {
  kind: 'file';
  /** Workspace-relative entry path. */
  path: string;
  port: null;
  /** The file's artifact record, which this link is the code of. */
  artifact_id?: string;
}

export interface AppShareLink extends ShareLinkBase {
  kind: 'app';
  /** The optional entry path on the served app. */
  path: string | null;
  port: number;
  artifact_id?: null;
  /**
   * 16 hex of the sha256 of the command that starts the app, null when none is
   * stored; absent from an older server. The app's grants are kept under it.
   */
  command_key?: string | null;
}

/** One item's stable `/a/<code>` link. Private unless `shared`. */
export type ShareLink = FileShareLink | AppShareLink;

export type ShareLinkTarget =
  | { kind: 'file'; path: string }
  | { kind: 'app'; port: number };

export interface SharedLinksResponse {
  links: ShareLink[];
}

/** A signed, expiring prefix the owner's iframes serve workspace files under. */
export interface FileGrant {
  /** `/api/v1/wsfiles/g/<grant>/`, relative to the API base. */
  prefix: string;
  /** Seconds the grant has left when it is answered. */
  expires_in: number;
}

// --- Artifacts ---

export type * from './artifacts';

// --- Workspace Files ---

export interface WorkspaceFile {
  name: string;
  path: string;
  type: 'file' | 'directory';
  size?: number;
  modified?: string;
  [key: string]: unknown;
}

export interface ListFilesResponse {
  workspace_id: string;
  path: string;
  files: WorkspaceFile[];
}

export interface ReadFileResponse {
  workspace_id: string;
  path: string;
  content: string;
  mime: string;
  truncated: boolean;
}

export interface WriteFileResponse {
  workspace_id: string;
  path: string;
  size: number;
}

export type UnsavedReason =
  | 'too_large'
  | 'path_too_long'
  | 'bad_name'
  | 'unreadable'
  | 'changed'
  | 'failed'
  | 'history_too_large'
  | 'history_held';

export interface UnsavedFile {
  path: string;
  reason: UnsavedReason;
  size?: number | null;
}

export interface BackupResponse {
  workspace_id: string;
  synced: number;
  skipped: number;
  deleted: number;
  errors: number;
  oversized: number;
  total_size: number;
  max_file_bytes: number | null;
  /** At most the first 100; `unsaved_count` is the full total. */
  unsaved: UnsavedFile[];
  unsaved_count: number;
}

export interface BackupStatusResponse {
  workspace_id: string;
  backed_up: string[];
  modified: string[];
  untracked: string[];
  total_backed_up_size: number;
  files_restore_incomplete: boolean;
  /** The computer's backup switch. */
  files_backup?: boolean;
  /** As on the workspace row: a restore offer waiting on the user. */
  files_restore_offered_at?: string | null;
}

// --- Subagent ---

export interface SubagentMessageResponse {
  success: boolean;
  tool_call_id: string;
  display_id: string;
  queue_position: number;
}

// --- Feedback ---

export interface FeedbackPayload {
  turn_index: number;
  rating: number;
  issue_categories?: string[] | null;
  comment?: string | null;
  consent_human_review?: boolean;
}

// --- OAuth ---

export interface OAuthStatus {
  connected: boolean;
  account_id: string | null;
  email: string | null;
  plan_type: string | null;
}

export interface CodexDeviceInitResponse {
  user_code: string;
  verification_url: string;
  interval: number;
}

export type CodexDevicePollResponse =
  | { pending: true }
  | { success: true; email: string; plan_type: string; account_id: string };

// --- News ---

export interface NewsArticle {
  id: string;
  title: string;
  url: string;
  source?: string;
  published_at?: string;
  tickers?: string[];
  [key: string]: unknown;
}

export interface NewsResponse {
  results: NewsArticle[];
  count: number;
  next_cursor: string | null;
}

// --- Earnings ---

export interface EarningsEntry {
  symbol: string;
  date: string;
  epsEstimated?: number;
  revenueEstimated?: number;
  [key: string]: unknown;
}

export interface EarningsCalendarResponse {
  data: EarningsEntry[];
  count: number;
}

// --- SSE Streaming ---

export interface StreamFetchResult {
  disconnected: boolean;
}

export type SSEEventCallback = (event: SSEEventData) => void;

export interface SSEEventData {
  event?: string;
  agent?: string;
  content?: string;
  timestamp?: string | number;
  metadata?: Record<string, unknown>;
  _eventId?: number | string;
  [key: string]: unknown;
}

// --- Chat Message Send Body ---

/** The fields a pack adds (`PackRequestContext`) sit after `additional_context`. */
export interface ChatMessageBody extends ArtifactCommentSendFields, PackRequestContext {
  workspace_id: string;
  messages: Array<{ role: string; content: string }>;
  locale: string;
  timezone: string;
  additional_context?: unknown;
  checkpoint_id?: string;
  fork_from_turn?: number;
  expected_latest_run_id?: string;
  llm_model?: string;
  reasoning_effort?: string;
  speed?: Speed;
  hitl_response?: HitlResponseBody;
}

export interface HandoffOverrides {
  report_back?: boolean;
  /** Omit to keep the proposal. An empty string restores the thread or account default. */
  model?: string;
  /** Saved on the analyst's thread. Empty inherits the usual setting, "none" turns reasoning off. */
  effort?: string;
}

/** One answer on a resume, including any changes made before approving. */
export interface HitlDecisionBody {
  type: string;
  message?: string;
  overrides?: HandoffOverrides | { terms: Record<string, unknown> };
}

/**
 * What one interrupt is answered with.
 *
 * `decisions` stays positional and answers every request the interrupt raised,
 * in the order it raised them. `order_decisions` answers the keyed ones by
 * attempt id, and both travel together on a mixed interrupt so neither half
 * has to be inferred from the other. A keyed request missing from the map is
 * refused by the server, so the client sends every one of them rather than
 * letting absence stand for approval.
 */
export interface HitlResumeEntry {
  decisions: HitlDecisionBody[];
  order_decisions?: Record<string, HitlDecisionBody>;
}

/** The `hitl_response` map a resume sends, keyed by interrupt id. */
export type HitlResponseBody = Record<string, HitlResumeEntry>;
