/** Computer and SSH types — machines a workspace runs on, their setup, moves and pairing */

import type { ResourceTier, UnsavedFile } from './api';

// --- Computer ---

/**
 * Lifecycle of the machine a workspace runs on. `running`, `error` and
 * `deleted` are the statuses the status stream treats as terminal; the rest
 * either settle on their own or wait for the user. On a machine the user
 * brings over SSH the server writes it from the connection: `running` is
 * connected and `stopped` disconnected (`stopped_at` saying since when).
 */
export type ComputerStatus =
  | 'creating'
  | 'starting'
  | 'running'
  | 'stopping'
  | 'stopped'
  | 'error'
  | 'deleted';

/** Where an `ssh` computer lives. */
export interface SshRuntimeChoice {
  runtime_profile: 'full' | 'minimal';
  reuse_dependencies: boolean;
}

export interface ComputerSsh {
  runtime_upgrade?: 'preparing' | 'waiting' | 'switching' | 'restarting' | 'failed' | null;
  runtime_options?: string[];
  runtime_profile?: SshRuntimeChoice['runtime_profile'] | null;
  reuse_dependencies?: boolean;
  host: string;
  port: number;
  username: string;
  fingerprint: string | null;
  /** Reached through the tunnel the machine opened; `host` is then only its name. */
  tunnel: boolean;
  /** Whether the tunnel is up now; null when the computer has none.
   *  @deprecated The computer's status follows its connection; read that.
   *  The status is the server's settled reading, not this moment's: a dropped
   *  tunnel reads running through a grace period, and longer while the
   *  gateway itself is settling, before it reads stopped. Only a
   *  held machine (`heldStopped`), whose status stays stopped whether or not
   *  its tunnel is up, reads this for whether it can be reached. */
  tunnel_connected: boolean | null;
  /** Why the machine is or isn't reachable, as its helper last told the
   *  server; null when nothing is known, and absent from an older server. */
  health?: ComputerSshHealth | null;
  /** Whether the machine stays awake on power so the agent can reach it,
   *  which its helper carries out on a Mac. A server that keeps it always
   *  sends the key: null while its owner was never asked. Absent (undefined)
   *  only from an older server, which can't take an answer, so the choice is
   *  not offered there (`KeepAwake`). */
  keep_awake?: boolean | null;
  /** Its helper is connected but too old to say why it goes away, keep the
   *  machine awake or run diagnostics; updating the app on that machine
   *  brings them. Absent from an older server. */
  helper_outdated?: boolean;
  /** How a Linux machine's helper was installed; null elsewhere and until the
   *  server looked. Absent, with the three below, from an older server. */
  helper_install?: 'standalone' | 'package' | null;
  /** Whether the server updates a standalone helper on its own; null for any other. */
  helper_auto_update?: boolean | null;
  /** The Linux helper version the server has, when newer than the machine's. */
  helper_newer?: string | null;
  /** The last update of a standalone helper did not work, so it stays on the version before. */
  helper_update_failed?: boolean;
  /** The tunnel is down because its machine paired again, as with another account or server. Reconnecting brings it back. */
  paired_elsewhere?: boolean;
  /** Answered by the app's helper (remote control of a Mac) rather than the machine's own sshd. */
  helper: boolean;
  /** The port machines dial the connection server on; null when not known
   *  and for a machine reached directly, absent from an older server. */
  gateway_port?: number | null;
  /** The system as `uname -s` names it ("Darwin", "Linux"); null on a computer added before it was kept. */
  os?: string | null;
  /** A Mac's model name ("MacBook Pro", "Mac Studio"); null elsewhere, and before it was read. */
  model?: string | null;
  /** The system and its version ("macOS 15.4", "Ubuntu 24.04 LTS"), read as the machine starts. Each of these is null until read. */
  distro?: string | null;
  /** As `uname -m` names it ("arm64", "x86_64"). */
  arch?: string | null;
  /** The processor as the system names it ("Apple M4 Max"). */
  cpu?: string | null;
  cores?: number | null;
  memory_bytes?: number | null;
  /** The most of the machine its agent may use, null each where unlimited.
   *  Null on a machine that cannot be limited, and from an older server. */
  limits?: ComputerLimits | null;
  /** What the owner should know of our key's line on the machine, as the
   *  server words it: that it cannot carry a restriction the service asks of
   *  it. Null when there is nothing to say, and from an older server. */
  key_line_note?: string | null;
  /** A Python update the machine could not take, so it runs on the
   *  environment it had. Null when there is none, and from an older server. */
  runtime_note?: ComputerRuntimeNote | null;
}

export interface ComputerLimits {
  memory_gb: number | null;
  cores: number | null;
}

export interface ComputerRuntimeNote {
  /** A kind this build does not know reads as `other`. */
  kind: 'packages' | 'space' | 'other' | (string & {});
  packages: string[];
  /** What stood in the way, in the server's words; empty when not known. */
  reason: string;
  /** When it was last tried. */
  at: string;
}

/**
 * Why a machine the user brings is or isn't reachable. `silent` is the
 * server's own reading of a tunnel that went quiet without a word; every other
 * reason is what the helper said (or reported over HTTPS when its tunnel
 * could not come up). Kept plain on the wire: a reason this build does not
 * know leaves the plain connected or disconnected.
 */
export type HealthReason =
  | 'connected'
  | 'asleep'
  | 'shut_down'
  | 'stopped'
  | 'updating'
  | 'removed'
  | 'blocked'
  | 'failing'
  | 'silent';

export interface ComputerSshHealth {
  /** A word this build does not know is kept as sent. */
  reason: HealthReason | (string & {});
  /** When the machine entered this state, where known. */
  since: string | null;
  /** The reason's facts: for `connected` the transport and the last run's
   *  outcome, for `blocked` and `failing` the helper's report with its checks. */
  detail: ComputerSshHealthDetail;
  helper_version: string | null;
  /** Unclean ends of the helper in the last 24 hours. */
  crashes_24h: number;
  /** Times its network lost the connection in the last 24 hours. Absent from an older server. */
  drops_24h?: number;
  /** It answered too late to be used in the last few minutes. Absent from an older server. */
  slow?: boolean;
  /** When the helper last sent a failure report. */
  reported_at: string | null;
}

/**
 * What came with a machine's health, each field where the reason has it: a
 * hello's and its state's while connected, an announcement's cause, or a
 * signed failure report's body. The server reads it into this shape, so a
 * field is absent or null, never of another type.
 */
export interface ComputerSshHealthDetail {
  /** How the helper's previous run ended: clean, unclean, lost or first. */
  last_run?: string | null;
  /** Its panic message, when there was one. */
  last_run_detail?: string | null;
  wsl?: boolean | null;
  arch?: string | null;
  /** The port its tunnel goes over, as the helper names it. */
  transport?: string | null;
  attempts?: number | null;
  last_error?: string | null;
  /** As the helper announced it: system sleep, shutdown, stopped, update or uninstall. */
  cause?: string | null;
  version?: string | null;
  os?: string | null;
  failing_since?: string | null;
  checks?: HelperCheck[] | null;
}

/** One of the helper's checks, as `langalpha-helper doctor` runs them. */
export interface HelperCheck {
  name: string;
  ok: boolean;
  /** A fixed kind, never free text; null when the check passed. */
  failure: string | null;
}

/** What the helper sent back when asked for diagnostics. */
export interface HelperDiagnostics {
  /** The ask it answered; null when the helper sent it without one. */
  id: string | null;
  collected_at: string;
  checks: HelperCheck[];
  /** Only when the ask included logs. */
  log_tail: string[] | null;
}

export interface Computer {
  computer_id: string;
  user_id: string;
  /** Execution backend. Kept plain like `status`: a kind this build does not
   *  know is still a real machine, and `providerLabel()` shows it as is. */
  kind: string;
  name: string;
  /** Wire value, kept plain: an unrecognized state is real, and
   *  `computerStatusUi()` fails safe on one. {@link ComputerStatus} types the
   *  status table instead, so adding a state there forces its copy. */
  status: string;
  resource_tier: ComputerSizeId;
  /** The size in numbers, once the server says; absent from an older one. */
  spec?: ComputerSize | null;
  is_always_on: boolean;
  /** The machine a workspace is bound to when it names no other. */
  is_primary: boolean;
  /** How many workspaces live on the machine, counted by the server: a list
   *  page a caller happens to hold is not that number. */
  workspace_count?: number;
  /** Home's turns run here while an own-machine primary is away, so it stays with no workspaces. */
  stands_in_for_home?: boolean;
  root_dir: string;
  /** The user's own machine, for an `ssh` computer; null for every other kind. */
  ssh: ComputerSsh | null;
  /** Whether the server keeps a backup of each workspace's files. Only a
   *  machine the user brings can turn it off; read absent as on. */
  files_backup?: boolean;
  /** Vendor id of the running machine. Owner-only, and null before first boot. */
  provider_ref?: string | null;
  created_at?: string;
  updated_at?: string;
  last_activity_at?: string | null;
  stopped_at?: string | null;
  config?: Record<string, unknown>;
  /** Last disk reading. Null when never measured, or on a local machine with
   *  no storage quota, where `df` would report the host's disk. */
  disk?: ComputerDisk | null;
  /** The last spec change and how it went. The change runs after its request
   *  has answered, so this row is where its outcome is read. */
  spec_change?: ComputerSpecChange | null;
  /** Why the last start failed, kept until a start succeeds or a reinstall or
   *  reconnect is accepted. Absent from an older server. */
  start_failure?: ComputerStartFailure | null;
  /** Make primary, asked with the create (`ComputerCreate.make_primary`);
   *  null once applied, or when none was asked. */
  make_primary?: ComputerMakePrimaryIntent | null;
  /** A remove waiting on Home's move off it (`home_to`), or how one ended
   *  without the computer going. */
  removal?: ComputerRemoval | null;
  /** Its last move to another computer, without the report. Owner-only. */
  move?: ComputerMove | null;
  /** The cloud computer its last move left, kept to move back to. */
  kept?: { kind: string; until: string } | null;
  /** What its browser is set to. Absent from an older server. */
  browser?: ComputerBrowser;
}

/** How sharply the computer's live browser view is drawn. */
export type BrowserQuality = 'light' | 'standard' | 'sharp' | 'retina';

/** What a computer's browser is set to, as its machine is handed it. */
export interface ComputerBrowser {
  /** Null follows the computer's size. */
  quality: BrowserQuality | null;
  /** Sites stay signed in between the browser's starts; never on a computer
   *  holding shared workspaces. */
  signins: boolean;
  /** It also shows as a window on the Mac's screen. */
  window: boolean;
  /** The computer can show one: a Mac under remote control. */
  window_available: boolean;
}

/** Why the server did not carry out what its owner asked of a computer, in its own sentence. */
export interface ComputerIntentError {
  /** A move refusal code, or a removal refusal code. */
  code: string;
  message: string;
}

/** `pending` until the first start completes; `dropped` with Make primary's refusal. */
export interface ComputerMakePrimaryIntent {
  state: 'pending' | 'dropped';
  error: ComputerIntentError | null;
}

/**
 * `moving_workspaces` while the ones the user keeps go, one at a time;
 * `workspaces_not_moved` when `workspace_name` could not, so it and the
 * computer stay; `waiting_for_home` while Home's move `move_id` runs; `home_did_not_move`
 * when it failed or was cancelled, and the computer stays primary;
 * `not_removed` when all moved but the remove was then refused; `removed`
 * once the computer is gone, `removed` saying what it left behind (null when
 * that was not recorded).
 */
export interface ComputerRemoval {
  state: 'moving_workspaces' | 'workspaces_not_moved' | 'waiting_for_home' | 'home_did_not_move' | 'not_removed' | 'removed';
  move_id: string;
  /** Workspaces moved off it so far, out of `to_move`. Absent from an older server. */
  moved?: number;
  to_move?: number;
  /** The workspace moving, or the one that could not. */
  workspace_id?: string | null;
  workspace_name?: string | null;
  error: ComputerIntentError | null;
  removed?: ComputerRemoveResponse | null;
}

/** What fixes a failed start, decided by the server from its code. */
export type StartFailureRemedy = 'reinstall' | 'reconnect' | 'retry';

export interface ComputerStartFailure {
  /** `folder_marked`, an SSH connect code (`root_dir`, `not_connected`,
   *  `install_failed`, ...), or `start_failed`. Kept plain: the remedy is what the client acts on. */
  code: string;
  /** A user-facing sentence from the server. */
  message: string;
  /** On `folder_marked`: the computer whose folder it is, one this account
   *  does not have. */
  owner?: string | null;
  /** On `folder_marked`: whether that computer's setup never finished, so
   *  nothing has run there. Null or absent where the server doesn't know. */
  owner_unfinished?: boolean | null;
  remedy: StartFailureRemedy;
  at: string;
}

/** `POST /computers/{id}/reinstall`: keep the folder (taking it back) or move to a new one. */
export type ComputerReinstall =
  | {
      folder: 'take_back';
      /** The computer the user was shown holding the folder (`start_failure.owner`). */
      take_over?: string;
      /** The user was told that computer never finished its setup, so one that has since is refused. */
      take_over_unfinished?: boolean;
    }
  | {
      folder: 'new';
      root_dir: string;
      /** The owner a 409 `folder_marked` named for the new folder, which the user chose to take. */
      take_over?: string;
    };

/** `POST /computers/{id}/reconnect`: the target a pairing bound to the computer reached. */
export type ComputerReconnectTarget = SshTarget & {
  host_key: string;
  /** The owner a 409 `folder_marked` named for the computer's folder, which the user chose to take back. */
  take_over?: string;
  /** After a 409 `different_machine`: the user chose to move the computer to this machine. */
  move?: boolean;
};

export type SpecChangeState = 'in_progress' | 'succeeded' | 'failed';

/** Why a spec change that was accepted later failed. */
export type SpecChangeErrorCode =
  | 'turn_active'
  | 'backup_incomplete'
  | 'busy'
  | 'interrupted'
  | 'disk_too_small'
  | 'not_allowed'
  | 'unknown';

export interface ComputerSpecChangeError {
  code: SpecChangeErrorCode;
  /** A user-facing sentence from the server, always present. */
  message: string;
  /** The files a backup could not take; may be empty. */
  files: UnsavedFile[];
}

export interface ComputerSpecChange {
  target_tier: ComputerSizeId;
  from_tier: ComputerSizeId;
  state: SpecChangeState;
  error?: ComputerSpecChangeError | null;
  started_at: string;
  finished_at?: string | null;
}

/** How close a machine's disk is to full, decided server-side from free bytes. */
export type ComputerDiskLevel = 'healthy' | 'notice' | 'warning' | 'critical';

export interface ComputerDisk {
  used_bytes: number;
  total_bytes: number;
  free_bytes: number;
  measured_at: string;
  level: ComputerDiskLevel;
}

/** One workspace folder's share of the machine's disk. */
export interface ComputerStorageWorkspace {
  workspace_id: string;
  name: string;
  dir_name: string | null;
  bytes: number;
}

/**
 * `GET /computers/{id}/storage`. `live` is false when the machine is not
 * running: the reading is the stored one and the breakdown is empty.
 */
export interface ComputerStorage {
  disk: ComputerDisk | null;
  workspaces: ComputerStorageWorkspace[];
  other_bytes: number;
  live: boolean;
}

export interface ComputersResponse {
  computers: Computer[];
  total?: number;
}

export interface ComputerActionResponse {
  computer_id: string;
  status: string;
  message?: string;
}

/** `DELETE /api/v1/computers/{id}` */
export interface ComputerRemoveResponse {
  /** What happened to our key line on an SSH computer's machine; null for other kinds, and when remove_key was false. */
  key: ComputerKeyRemoval | null;
  /** What happened to the app's files on an SSH computer's machine; null unless delete_files was asked. */
  files?: ComputerFilesRemoval | null;
  /** A Claude Code token left on an SSH computer's machine; null when none is, absent from an older backend. */
  token?: ComputerTokenRemoval | null;
  /** The named workspaces it deleted, not one moved off it meanwhile; absent from an older backend. */
  workspaces_deleted?: string[];
  /** On a 202: Home is moving to `home_to` first, and the computer is
   *  removed once it has. `GET /computers/{id}/removal` says how it ended. */
  move_id?: string | null;
}

export interface ComputerFilesRemoval {
  outcome: 'deleted' | 'unreached' | 'failed';
  /** The root folder stays, holding files the owner put there. */
  root_kept: boolean;
  /** ~/.langalpha stays, since another computer on the login uses it. */
  runtime_kept: boolean;
}

export interface ComputerTokenRemoval {
  /** The machine was not reached (unreached), or answered but could not delete it (failed); either way it last held a token file of the computer's. */
  outcome: 'unreached' | 'failed';
  /** The token file on the machine, for deleting it by hand. */
  path: string;
}

export interface ComputerKeyRemoval {
  outcome: 'removed' | 'kept' | 'skipped' | 'unreached';
  /** On `kept`: the name of the user's other computer that still logs in with the key. */
  used_by: string | null;
  /** The key's SHA256 fingerprint ("SHA256:...") and its comment ("langalpha"), for removing it by hand. */
  fingerprint: string | null;
  comment: string | null;
}

/** One entry of `GET /api/v1/computers/providers`. */
export interface ComputerProviderOption {
  /** A sandbox backend, plain like {@link Computer.kind}: a deployment can
   *  offer one this build does not know. */
  kind: string;
  /** The deployment's default, which a create without `kind` lands on. */
  is_default: boolean;
  /** False when the user's plan lacks it; null when it is not gated or the
   *  platform did not say, which is treated as allowed. */
  allowed: boolean | null;
  /** The sizes it offers, smallest first, from its server config. Empty for a
   *  machine the user sizes; absent from an older server, which is unknown. */
  tiers?: ComputerTierSpec[];
  /** What a computer created here unnamed is called, before numbering; absent
   *  from an older server. */
  default_name?: string;
  /** The values a size of the user's own can take; absent where only the
   *  named sizes run. */
  sizes?: ComputerSizeRange | null;
  /** Whether a size change keeps the whole disk, installed programs included,
   *  and not only the workspace files. Absent from an older server: it doesn't. */
  keeps_disk_on_resize?: boolean;
}

/** What a computer is made of. */
export type ComputerSize = Omit<ComputerTierSpec, 'tier'>;

/** The id the server keeps a size of the user's own under, which spells it out. */
export type CustomSizeId = `c${number}-m${number}-d${number}`;

/** The size a computer is kept at: a named one, or the user's own. */
export type ComputerSizeId = ResourceTier | CustomSizeId;

/** What a provider's computers use an hour while running, in credits. */
export interface ComputerCreditRate {
  per_vcpu: number;
  per_memory_gib: number;
  /** For each GiB past `free_disk_gib`; 0 where the provider charges nothing for disk. */
  per_disk_gib: number;
  free_disk_gib: number;
  /** Set where a computer uses credits for what it does, not for its size: an
   *  hour left idle, the amounts above being for one fully used. */
  idle_per_hour?: number | null;
  /** There too: what an hour has used for this user on average lately. */
  usual_per_hour?: number | null;
}

/** What running a computer uses, and how long the user likely runs one. */
export interface ComputerRunningCost {
  /** By the provider's kind. */
  rates: Record<string, ComputerCreditRate>;
  /** False while it is only shown and uses no credits. */
  charged: boolean;
  /** Hours a month, a rough guess: the user's own last month, or the middle person's. */
  monthly_hours?: number | null;
  hours_basis?: 'own' | 'others' | null;
}

/** The most the user's cloud computers may add up to; -1 is unlimited. */
export interface ComputerAllowance {
  /** Over the computers running at once, as is `memory_gib`. */
  vcpu: number;
  memory_gib: number;
  /** Over every computer kept, stopped ones included. */
  disk_gib: number;
  /** Whether a plan the user can move to allows more. */
  can_grow: boolean;
  /** The size a computer left to the plan is built at. */
  automatic_tier: ResourceTier;
}

/** Every CPU count, memory and disk a provider runs, smallest first. */
export interface ComputerSizeRange {
  cpu: number[];
  memory_gib: number[];
  disk_gib: number[];
}

/** One size a provider offers, as its server config defines it. */
export interface ComputerTierSpec {
  tier: string;
  cpu: number;
  memory_gib: number;
  disk_gib: number;
}

/** The providers a user can create a computer on, default first. */
export interface ComputerProvidersResponse {
  providers: ComputerProviderOption[];
  /** Whether this server runs a tunnel gateway, which a machine that cannot be dialed connects out to. */
  tunnels: boolean;
  /** Whether a pairing here gives a command that adds a Windows PC. */
  windows?: boolean;
  /** How long a hosted computer stays up unused, by the readiness its owner
   *  picked; null where the server stops none, absent from an older server. */
  idle_stop?: IdleStopProfiles | null;
}

/** Minutes a hosted computer stays up, by what used it last. */
export interface IdleStayMinutes {
  /** An automation's or a wakeup's turn. */
  unattended: number;
  /** A start ahead of a message that never came. */
  warm: number;
  /** Its owner's own use. */
  inactive: number;
}

export type IdleStopProfiles = Record<'saver' | 'balanced' | 'ready', IdleStayMinutes>;

// --- Workspace move ---

/**
 * Where a move to another computer is. The first four are a move still
 * running (`preparing` and `backing_up` can still be cancelled); the last
 * three are how it ended.
 */
export type WorkspaceMovePhase =
  | 'preparing'
  | 'backing_up'
  | 'staged'
  | 'committed'
  | 'done'
  | 'failed'
  | 'cancelled';

/**
 * Why a move was refused up front (the 409's `detail`) or failed later (the
 * move's `error`): one shape for both. `message` is the server's sentence,
 * written to be shown as is.
 */
export interface WorkspaceMoveError {
  code: string;
  message: string;
  /** For `backup_incomplete`: the files the backup could not save. */
  files?: UnsavedFile[];
}

/** `GET /workspaces/{id}/move`: the workspace's latest move. */
export interface WorkspaceMove {
  move_id: string;
  workspace_id: string;
  source_computer_id: string;
  target_computer_id: string;
  /** Home moving because its target is being made primary; the flip lands when the move commits. */
  make_primary: boolean;
  /** Restored onto the target from the workspace's backup, without the source. */
  from_backup?: boolean;
  phase: WorkspaceMovePhase;
  error?: WorkspaceMoveError | null;
  created_at: string;
  committed_at?: string | null;
  finished_at?: string | null;
}

/**
 * `backing_up` until the report is ready to read, `ready` while it waits for
 * the owner, `moving` once they went on, `starting` where the computer itself
 * was put on another provider and comes up there.
 */
export type ComputerMovePhase = 'backing_up' | 'ready' | 'moving' | 'starting' | 'done' | 'failed' | 'cancelled';

/** What a move would leave behind, by name. */
export interface ComputerMoveReport {
  /** The files the backup could not save, the first 200 of `unsaved_count`. */
  unsaved: (UnsavedFile & { workspace_id: string; workspace: string })[];
  unsaved_count: number;
  packages: string[];
  /** Files and folders outside its workspaces. */
  outside: string[];
  /** Folders a backup leaves out, such as node_modules. */
  left_out: string[];
  needs_bytes: number | null;
  /** Null while it is not known. */
  has_bytes: number | null;
  /** The backup it moves from, for a move `from_backup`. */
  backup_at: string | null;
}

/** `GET /computers/{id}/move`: a whole computer's last move. */
export interface ComputerMove {
  move_id: string;
  source_computer_id: string;
  /** The computer it goes to, or the one made for it once it is; null where the computer itself is put on `target_kind`. */
  target_computer_id: string | null;
  target_kind: string | null;
  target_name: string | null;
  target_tier: ComputerSizeId | null;
  back: boolean;
  from_backup: boolean;
  phase: ComputerMovePhase;
  done_count: number;
  total_count: number;
  report: ComputerMoveReport | null;
  error: { code: string; message: string; workspace_name: string | null } | null;
  /** After `source_unavailable`, the backup a move could still be made from. */
  backup_at: string | null;
  created_at: string;
  finished_at: string | null;
}

/** Where a computer goes: one that is there, a new one, or back to the one its last move left. */
export type ComputerMoveTarget =
  | { computer_id: string }
  | { new: { kind: string; name?: string; resource_tier?: string; spec?: ComputerSize } }
  | { back: true };

/** The disk a move needs where it goes, by what was last backed up. */
export interface ComputerMoveNeeds {
  /** The disk of a computer made for it. */
  new_bytes: number;
  /** Free disk on a computer that is there. */
  beside_bytes: number;
}

/** `POST /computers/{id}/make-primary`: flipped now, or Home moves first and `move` runs it. */
export interface MakePrimaryResponse {
  computer_id: string;
  is_primary: boolean;
  move: WorkspaceMove | null;
}

/** Request body for `POST /api/v1/computers`. Tier is the machine's, not a workspace's. */
export interface ComputerCreate {
  name?: string;
  resource_tier?: ResourceTier;
  /** A size of the user's own, in place of `resource_tier`. */
  spec?: ComputerSize;
  /** Omitted means the deployment's default provider. */
  kind?: string;
  /** The target of an `ssh` computer, with the host key it answered with when the server connected. */
  ssh?: SshTarget & Partial<SshRuntimeChoice> & {
    host_key: string;
    root_dir?: string;
    /** The owner a 409 `folder_marked` named, whose folder the user chose to take over. */
    take_over?: string;
  };
  /** Keep a backup of each workspace's files. Omitted means on; the server
   *  refuses off for a machine it runs. */
  files_backup?: boolean;
  /** Make it primary, moving Home onto it, once its first start completes;
   *  one the server can't apply shows in the computer's `make_primary`. */
  make_primary?: boolean;
}

export interface SshTarget {
  host: string;
  port: number;
  username: string;
  /** Set for a machine reached through a tunnel; `host` is then only its name and `port` its own SSH port. */
  tunnel_id?: string | null;
}

/** `GET /api/v1/computers/ssh/key`: the key the user authorizes on their machine. */
export interface SshKeyResponse {
  public_key: string;
  fingerprint: string;
  authorized_keys_command: string;
}

/** `POST /api/v1/computers/ssh/probe` success. */
interface RuntimeDownload {
  download_bytes: number;
  reuse_bytes: number;
  matches: number;
}

export interface RuntimeEstimate {
  full: RuntimeDownload;
  minimal: RuntimeDownload;
  system_python: boolean;
}

export interface SshProbeResult {
  runtime_estimate?: RuntimeEstimate | null;
  runtime_profiles?: boolean;
  host_key: string;
  fingerprint: string;
  os: string;
  arch: string;
  distro: string;
  home: string;
  shell: string;
  is_root: boolean;
  has_sudo: boolean;
  disk_free_bytes: number | null;
  supported: boolean;
  problems: string[];
  /** The folder a computer created without one works in: `~/langalpha`, or the next free `~/langalpha-N`. */
  suggested_root_dir: string;
  /** The machine's own name, the default name of the computer; empty when it gave none. */
  hostname: string;
  /** A Mac's model name ("MacBook Pro"); empty elsewhere, and from an older server. */
  model?: string;
  /** Answered by the app's helper (remote control of a Mac) rather than the machine's own sshd. */
  helper: boolean;
  /** Whether an organization's Claude Code policy is installed there, which
   *  keeps Claude Code from running. Absent from an older server. */
  claude_code_blocked?: boolean;
}

export type SshProbeErrorCode =
  | 'auth_failed'
  | 'key_line_refused'
  | 'key_type_refused'
  | 'unreachable'
  | 'not_connected'
  | 'gateway_unreachable'
  | 'script_failed'
  | 'private_address'
  | 'timeout'
  | 'host_key_mismatch'
  | 'unsupported'
  | 'expired'
  | 'rate_limited';

/** A refusal's code: one this build words, or one it shows in the server's words. */
export type SshErrorCode = SshProbeErrorCode | (string & {});

/** `POST /api/v1/computers/ssh/pairings`: a one-line command that checks a machine in. */
export interface SshPairing {
  token: string;
  /** `echo 'url = "<script_url>"' | curl -fsSL -K - | sh`, run on the machine as the login to use. */
  command: string;
  linux_helper_command?: string | null;
  /** The same install through the CLI on npm, for a machine with Node.js. */
  cli_command?: string | null;
  /** One line for PowerShell on a Windows PC. */
  windows_command?: string | null;
  /** Opens, on a Windows PC that command connected, the program there that puts its connection right. */
  windows_fix_link?: string | null;
  linux_helper_pairing_code?: string | null;
  script_url: string;
  expires_at: string;
  /** The command reaches the server only from the machine running it, so it adds that machine alone. */
  local_only: boolean;
}

export type SshPairingState = 'waiting' | 'checking' | 'tunneling' | 'ready' | 'failed';

/** What the pairing script reported about the machine it ran on. */
export interface SshPairingMachine {
  username: string;
  hostname: string;
  /** `uname -s`: Linux or Darwin; empty when the script could not tell. */
  os: string;
  addresses: string[];
}

/** `GET /api/v1/computers/ssh/pairings/{token}`, and the answer to its `/connect`. */
export interface SshPairingStatus {
  status: SshPairingState;
  expires_at: string;
  /** Set once the script checked in. */
  machine: SshPairingMachine | null;
  /** Set with `probe` once ready: the address the server reached. */
  target: SshTarget | null;
  probe: SshProbeResult | null;
  /** Set when failed. */
  error: { code: SshErrorCode; message: string } | null;
}
