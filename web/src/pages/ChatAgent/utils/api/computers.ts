/**
 * Computer endpoints: the machine a workspace runs on.
 *
 * `POST /computers` is the only route here that allocates anything, so it is
 * the only one that can be refused for capacity; every other call is about a
 * machine the user already has.
 */
import { api, type RequestConfig } from '@/api/client';
import type { ComputerLimits, SshRuntimeChoice } from '@/types/api';
import type {
  Computer,
  ComputerActionResponse,
  ComputerBrowser,
  ComputerCreate,
  ComputerMove,
  ComputerMoveNeeds,
  ComputerMoveTarget,
  ComputerProvidersResponse,
  ComputerReconnectTarget,
  ComputerReinstall,
  ComputerRemoval,
  ComputerRemoveResponse,
  ComputerStorage,
  ComputersResponse,
  HelperDiagnostics,
  MakePrimaryResponse,
  SshKeyResponse,
  SshPairing,
  SshPairingStatus,
  SshProbeResult,
  SshTarget,
  ComputerSize,
  ResourceTier,
  UnsavedFile,
} from '@/types/api';

import { apiErrorDetail, apiErrorStatus } from '@/api/errors';
import { streamStatusEvents, type StatusFrame } from './statusStream';

// Matches the workspace module's bounds: starting a machine legitimately runs
// tens of seconds, while a read that hangs should surface as a failure.
const COMPUTER_MUTATION_TIMEOUT_MS = 120000;
const WORKSPACES_REMOVAL_TIMEOUT_MS = 600000;
// `du` across every folder on the machine. The server bounds the reading at the
// exec's 30 s plus a 5 s connect, then answers the stored reading instead of
// failing; wait past that so a slow machine shows its last reading.
const COMPUTER_STORAGE_TIMEOUT_MS = 45000;

export async function getComputers(): Promise<ComputersResponse> {
  const { data } = await api.get<ComputersResponse>('/api/v1/computers');
  return data;
}

/**
 * The providers a new computer can go on, default first, each with whether
 * the user's plan allows it. One entry means there is no choice to offer.
 */
export async function getComputerProviders(): Promise<ComputerProvidersResponse> {
  const { data } = await api.get<ComputerProvidersResponse>('/api/v1/computers/providers');
  return data;
}

/**
 * Create a computer. The tier is picked here because it is the machine's
 * property, not a workspace's, and is sent only when given: a tier sent marks
 * the size as the owner's choice, which then stops following the plan, so a
 * caller whose user picked none leaves it to the server. In platform mode this is the metered route: a
 * refusal arrives as a 429 whose `detail.message` is the platform's own
 * wording, which the shared API client puts on `err.rateLimitInfo`, or as a
 * 403 when the plan lacks the tier or the provider. With no name the server
 * picks one from the provider.
 */
export async function createComputer(body: ComputerCreate = {}): Promise<Computer> {
  const { data } = await api.post<Computer>(
    '/api/v1/computers',
    {
      ...(body.name ? { name: body.name } : {}),
      ...(body.resource_tier ? { resource_tier: body.resource_tier } : {}),
      ...(body.spec ? { spec: body.spec } : {}),
      ...(body.kind ? { kind: body.kind } : {}),
      ...(body.ssh ? { ssh: body.ssh } : {}),
      ...(body.files_backup !== undefined ? { files_backup: body.files_backup } : {}),
      ...(body.make_primary !== undefined ? { make_primary: body.make_primary } : {}),
    },
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/**
 * Start a stopped computer. `{ lazy: true }` returns 202 immediately with
 * status 'starting' and continues in the background, which is what a UI that
 * then watches the status stream wants.
 */
export async function startComputer(
  computerId: string,
  opts: { lazy?: boolean } = {},
): Promise<ComputerActionResponse> {
  if (!computerId) throw new Error('Computer ID is required');
  const params = opts.lazy ? '?lazy=true' : '';
  const { data } = await api.post<ComputerActionResponse>(
    `/api/v1/computers/${computerId}/start${params}`,
    null,
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/**
 * Set a stopped SSH computer up again on its machine after a start that
 * failed on its folder: take the folder back from the computer whose it is
 * now, or move to a new folder. A 202 says 'starting', and the start runs in
 * the background as a lazy one does. Refusals are a coded `detail`:
 * `folder_owned` (409, the folder is another computer of this account's),
 * `folder_marked` (409, the new folder is another computer's, with its
 * `owner`), `root_dir` (422, the new folder cannot be used), `not_stopped`,
 * `spec_in_progress`, `not_ssh`.
 */
export async function reinstallComputer(computerId: string, body: ComputerReinstall): Promise<ComputerActionResponse> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<ComputerActionResponse>(`/api/v1/computers/${computerId}/reinstall`, body, {
    timeout: COMPUTER_MUTATION_TIMEOUT_MS,
  });
  return data;
}

/**
 * Point an SSH computer at the connection a pairing bound to it reached, and
 * start it. A 202 says 'starting'. A 409 `folder_marked` means the machine
 * answered but its folder is another computer's now; sent again with that
 * `take_over`, the folder is taken back.
 */
export async function reconnectComputer(
  computerId: string,
  ssh: ComputerReconnectTarget,
): Promise<ComputerActionResponse> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<ComputerActionResponse>(
    `/api/v1/computers/${computerId}/reconnect`,
    { ssh },
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/** Stop a running computer, preserving its files. Every workspace on it stops with it. */
export async function stopComputer(computerId: string): Promise<ComputerActionResponse> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<ComputerActionResponse>(
    `/api/v1/computers/${computerId}/stop`,
    null,
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export async function archiveComputer(computerId: string): Promise<ComputerActionResponse> {
  const { data } = await api.post<ComputerActionResponse>(
    `/api/v1/computers/${computerId}/archive`, null, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

type BrowserInstallation = 'missing' | 'installing' | 'ready' | 'unusable' | 'unavailable';

export async function getBrowserInstallation(computerId: string): Promise<BrowserInstallation> {
  const { data } = await api.get<BrowserInstallation>(
    `/api/v1/computers/${computerId}/ssh/runtime/browser`, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export async function installComputerBrowser(computerId: string): Promise<BrowserInstallation> {
  const { data } = await api.post<BrowserInstallation>(
    `/api/v1/computers/${computerId}/ssh/runtime/browser`, null, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export interface SystemProgram {
  name: 'curl' | 'tar' | 'unzip' | 'git' | 'make' | 'Xvfb' | 'ffmpeg' | 'pdftotext';
  path: string | null;
  package: string | null;
  version: string | null;
  status: 'ready' | 'missing' | 'failed';
}

export interface SystemInventory {
  helper_version: string;
  apt: boolean;
  programs: SystemProgram[];
}

export async function getSystemDependencies(id: string) {
  const { data } = await api.get<SystemInventory | null>(
    `/api/v1/computers/${id}/ssh/runtime/dependencies`, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export interface AutomaticStart {
  /** Whether Windows keeps the PC's Linux environment running; null when it did not say, and on any other machine. */
  automatic_start?: boolean | null;
}

export type RuntimeHealth = Record<'python' | 'packages' | 'tools' | 'files' | 'browser', boolean> & AutomaticStart;

export async function checkComputerRuntime(computerId: string): Promise<RuntimeHealth> {
  const { data } = await api.post<RuntimeHealth>(
    `/api/v1/computers/${computerId}/ssh/runtime/check`, null, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export async function turnOnAutomaticStart(computerId: string): Promise<AutomaticStart> {
  const { data } = await api.post<AutomaticStart>(
    `/api/v1/computers/${computerId}/ssh/automatic-start`, null, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export async function repairComputerRuntime(computerId: string): Promise<ComputerActionResponse> {
  const { data } = await api.post<ComputerActionResponse>(
    `/api/v1/computers/${computerId}/ssh/runtime/repair`, null, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export interface RuntimeDetails {
  version: string;
  executable: string;
  binary: string;
  managed: boolean;
  system_available: boolean;
  chrome: string | null;
  installed: Record<string, string>;
  options: Record<string, string[]>;
  receipt: null | {
    downloaded: number;
    saved: number;
    packages: { name: string; version: string; source: string | null; rejected: string | null }[];
  };
}

export async function getRuntimeDetails(id: string): Promise<RuntimeDetails> {
  const { data } = await api.get<RuntimeDetails>(`/api/v1/computers/${id}/ssh/runtime/details`, {
    timeout: COMPUTER_MUTATION_TIMEOUT_MS,
  });
  return data;
}

export async function previewRuntime(id: string, options: string[]) {
  const { data } = await api.post<{ download_bytes: number; reused: number; system_python: boolean; estimated: boolean }>(
    `/api/v1/computers/${id}/ssh/runtime/preview`, { options }, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export async function upgradeComputerRuntime(computerId: string, options?: string[]): Promise<ComputerActionResponse> {
  const { data } = await api.post<ComputerActionResponse>(
    `/api/v1/computers/${computerId}/ssh/runtime/upgrade`, options ? { options } : null, { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export async function setComputerRuntime(computerId: string, choice: SshRuntimeChoice): Promise<Computer> {
  const { data } = await api.put<Computer>(`/api/v1/computers/${computerId}/ssh/runtime`, choice);
  return data;
}

export async function renameComputer(computerId: string, name: string): Promise<Computer> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.patch<Computer>(`/api/v1/computers/${computerId}`, { name });
  return data;
}

/**
 * Whether a Mac stays awake on power so the agent can reach it, read back as
 * `ssh.keep_awake`. The server passes it on to the machine's helper; a 409
 * says the computer has no tunnel to carry it.
 */
export async function setComputerKeepAwake(computerId: string, keepAwake: boolean): Promise<void> {
  if (!computerId) throw new Error('Computer ID is required');
  await api.put(`/api/v1/computers/${computerId}/ssh/keep-awake`, { keep_awake: keepAwake });
}

/** Whether the server updates a Linux machine's standalone helper on its own; every computer on the machine shares it. */
export async function setHelperAutoUpdate(computerId: string, autoUpdate: boolean): Promise<void> {
  if (!computerId) throw new Error('Computer ID is required');
  await api.put(`/api/v1/computers/${computerId}/ssh/helper-updates`, { auto_update: autoUpdate });
}

/**
 * Ask a connected machine's helper to run its checks, and with `logs` to send
 * its recent log lines too. The answer arrives later on
 * {@link getHelperDiagnostics} under the returned id; a 409 says why the
 * machine can't be asked now (its tunnel is down).
 */
export async function requestHelperDiagnostics(
  computerId: string, logs: boolean, config: Pick<RequestConfig, 'signal'> = {},
): Promise<{ id: string }> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<{ id: string }>(`/api/v1/computers/${computerId}/ssh/diagnostics`, { logs }, config);
  return data;
}

/** The latest diagnostics the machine sent back; a 404 until it ever has. */
export async function getHelperDiagnostics(
  computerId: string, config: Pick<RequestConfig, 'signal'> = {},
): Promise<HelperDiagnostics> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.get<HelperDiagnostics>(`/api/v1/computers/${computerId}/ssh/diagnostics`, config);
  return data;
}

/** The structured `detail` of a 409 from the spec route. */
export interface SpecConflictDetail {
  code: 'turn_active' | 'spec_in_progress' | 'busy' | 'backup_incomplete';
  message: string;
  files?: UnsavedFile[];
}

/** The 409 a spec request was refused with, or null for any other failure. */
export function specConflictDetail(err: unknown): SpecConflictDetail | null {
  if (apiErrorStatus(err) !== 409) return null;
  const detail = apiErrorDetail(err);
  // The server's contract for this route; narrowed once, here.
  return detail && typeof detail === 'object' && 'code' in detail ? (detail as SpecConflictDetail) : null;
}

/**
 * Ask for a size change, to a named size or to the numbers of the user's own. The server answers 202 once the change is accepted
 * and runs it afterwards (a backup and a recreate take minutes), so the
 * returned row carries `spec_change` in progress and its outcome is read back
 * from the computer. A 200 means the machine is already at that tier. Up-front
 * refusals arrive as 403/429 (plan and quota, platform mode), or as a 409 with
 * a `SpecConflictDetail` (a turn running, a change or other operation already
 * in progress, a backup that could not finish). `planChanged`: the user is back
 * from the plan page, so the server reads the plan again before it refuses.
 */
export async function setComputerSpec(computerId: string, size: ResourceTier | ComputerSize, planChanged = false): Promise<Computer> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<Computer>(
    `/api/v1/computers/${computerId}/spec`,
    typeof size === 'string' ? { tier: size } : { spec: size },
    { params: planChanged ? { plan_changed: true } : undefined, timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/**
 * Move a whole computer. The server first backs it up and reports what the
 * backup misses, which `getComputerMove` reads back; nothing moves until
 * `goOnWithComputerMove`. A refusal is a 409 with a `{code, message}`: one for
 * work running on it names its threads in `running`, which `stopRunning` stops
 * first, and one for a computer out of reach (`source_unavailable`) says in
 * `backup_at` which backup `fromBackup` would move from.
 */
export async function moveComputer(
  computerId: string,
  target: ComputerMoveTarget,
  { fromBackup = false, stopRunning = false }: { fromBackup?: boolean; stopRunning?: boolean } = {},
): Promise<ComputerMove> {
  const { data } = await api.post<ComputerMove>(
    `/api/v1/computers/${computerId}/move`,
    { ...target, ...(fromBackup ? { from_backup: true } : {}), ...(stopRunning ? { stop_running: true } : {}) },
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/** The computer's last move, its report included; null when none was asked. */
export async function getComputerMove(computerId: string): Promise<ComputerMove | null> {
  const { data } = await api.get<ComputerMove | null>(`/api/v1/computers/${computerId}/move`);
  return data ?? null;
}

export async function getComputerMoveNeeds(computerId: string): Promise<ComputerMoveNeeds> {
  const { data } = await api.get<ComputerMoveNeeds>(`/api/v1/computers/${computerId}/move/needs`);
  return data;
}

/** Go on from the report of `moveId`. `without` is how many unsaved files it said, which the user agreed to leave; one that changed since, or another move's, is refused (`not_ready`). */
export async function goOnWithComputerMove(computerId: string, moveId: string, without: number, stopRunning = false): Promise<ComputerMove> {
  const { data } = await api.post<ComputerMove>(
    `/api/v1/computers/${computerId}/move/go`,
    { move_id: moveId, without, ...(stopRunning ? { stop_running: true } : {}) },
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/** Cancel a move while the computer itself has not changed. A workspace already moved stays where it went. */
export async function cancelComputerMove(computerId: string, moveId: string): Promise<ComputerMove> {
  const { data } = await api.delete<ComputerMove>(`/api/v1/computers/${computerId}/move`, { params: { move_id: moveId }, timeout: COMPUTER_MUTATION_TIMEOUT_MS });
  return data;
}

/** The workspaces a removal takes elsewhere first. */
export interface RemovalMove {
  /** The computer they move to. */
  to: string;
  workspaceIds: readonly string[];
  /** The user was told the computer can't be reached, so they and Home may come from their last backups. */
  fromBackup: boolean;
}

/** As many ids as a request line keeps well under the 8 KB proxies allow. */
const QUERY_WORKSPACES_MAX = 30;

/**
 * Remove a computer: its sandbox and everything on its disk go with it. The
 * server keeps a tombstone, which the list no longer returns, and answers what
 * became of our key line on an SSH computer's machine (`key`, null for other
 * kinds, for one a helper answers, and when `removeKey` was false).
 * `removeKey` is sent explicitly, so the choice the user saw is the one that
 * is made. `deleteWorkspaces` names the workspaces on it to delete first, the
 * ones the user was shown; one it does not name keeps the computer. They go in
 * the body, since a computer full of them would overflow a request line limit
 * in the query, and in the query too while they fit there, for a backend from
 * before the body and a proxy that drops a DELETE's body. `workspaces_deleted`
 * answers which went: one moved off it meanwhile still exists.
 * `deleteFiles`, on an SSH computer, also deletes the app's files from its
 * machine, the named workspaces' folders among them. It refuses
 * with a 409 whose `detail.code` says why: `primary` (make another computer
 * primary first, which moves Home there), `only_computer` (the user's only
 * computer; another has to be added first), `has_workspaces`, `handback_owed`
 * (files written here while Home's own machine was away are still to be
 * copied back into Home), or `busy` (moving between states, being prepared,
 * changing spec, a workspace moving, or held by another action).
 * `homeTo`, on the primary, names where Home goes: Home moves there as Make
 * primary moves it, refused with Make primary's codes, and a 202 carries
 * that move's `move_id`; the computer goes once the move is done, and its
 * `removal` says how a removal that did not happen ended.
 * `move` takes workspaces elsewhere first, one after another and ahead of
 * Home, also on a 202. `getComputerRemoval` says how far either is.
 * A refusal for work running on the computer names its threads in
 * `detail.running` (`runningOnComputer`); `stopRunning` stops them first.
 */
export async function deleteComputer(
  computerId: string,
  {
    removeKey,
    deleteWorkspaces = [],
    deleteFiles = false,
    homeTo = null,
    move = null,
    stopRunning = false,
  }: {
    removeKey: boolean;
    deleteWorkspaces?: readonly string[];
    deleteFiles?: boolean;
    homeTo?: string | null;
    move?: RemovalMove | null;
    stopRunning?: boolean;
  },
): Promise<ComputerRemoveResponse> {
  if (!computerId) throw new Error('Computer ID is required');
  const params = new URLSearchParams({ remove_key: String(removeKey) });
  if (deleteFiles) params.set('delete_files', 'true');
  if (homeTo) params.set('home_to', homeTo);
  if (stopRunning) params.set('stop_running', 'true');
  if (deleteWorkspaces.length <= QUERY_WORKSPACES_MAX) {
    for (const id of deleteWorkspaces) params.append('delete_workspaces', id);
  }
  const { data } = await api.delete<ComputerRemoveResponse>(`/api/v1/computers/${computerId}`, {
    params,
    data: {
      delete_workspaces: deleteWorkspaces,
      ...(move && { move: { to: move.to, workspaces: move.workspaceIds, from_backup: move.fromBackup } }),
    },
    // Each workspace takes a last backup on its way out.
    timeout: deleteWorkspaces.length ? WORKSPACES_REMOVAL_TIMEOUT_MS : COMPUTER_MUTATION_TIMEOUT_MS,
  });
  return data;
}

/** How a remove that waits on moves off the computer goes, or ended, read even once it is gone. */
export async function getComputerRemoval(computerId: string): Promise<ComputerRemoval> {
  const { data } = await api.get<ComputerRemoval>(`/api/v1/computers/${computerId}/removal`);
  return data;
}

/**
 * Make this the computer new workspaces and Home land on. A 200 means the
 * flip landed now (Home was on no computer yet, or already on this one). A
 * 202 means Home's files move first: `move` is that move, read back like any
 * other, and the flip lands when it commits. `fromBackup` lays Home on it
 * from Home's last backup, for when Home's computer can't be reached.
 * `turnOnBackup` turns this computer's file backup on first, in the same
 * request, so one with it off can take Home. Refusals are a 409 in the
 * move's error shape (`moveRefusal`), among them `not_backed_up` (this
 * computer's file backup is off) and `no_backup`.
 */
export async function makeComputerPrimary(
  computerId: string,
  { fromBackup = false, turnOnBackup = false }: { fromBackup?: boolean; turnOnBackup?: boolean } = {},
): Promise<MakePrimaryResponse> {
  if (!computerId) throw new Error('Computer ID is required');
  const body = { ...(fromBackup && { from_backup: true }), ...(turnOnBackup && { turn_on_backup: true }) };
  const { data } = await api.post<MakePrimaryResponse>(
    `/api/v1/computers/${computerId}/make-primary`,
    Object.keys(body).length ? body : null,
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/** Keep the machine running (idle auto-stop off). Enabling on a stopped machine starts it. */
export async function setComputerAlwaysOn(computerId: string, enabled: boolean): Promise<Computer> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<Computer>(
    `/api/v1/computers/${computerId}/always-on`,
    { enabled },
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

export type { BrowserQuality } from '@/types/api';

/** The choices a save may change; only the keys present are sent. */
export type BrowserChoices = Partial<Pick<ComputerBrowser, 'quality' | 'window' | 'signins'>>;

/** `applied` is false when the machine is running and did not take the save,
 *  which then waits for the computer's next use. */
export interface BrowserChoicesSaved {
  browser: ComputerBrowser;
  applied: boolean;
}

/**
 * Change what the computer's browser is set to. A null quality follows the
 * computer's size. The open browser keeps the way it started, since changing it
 * would restart the browser, so a change applies the next time it opens. Every
 * save of `signins` signs the browser out of every site, so saving it as it is
 * signs out. Only a Mac under remote control can show a window.
 */
export async function setComputerBrowser(computerId: string, patch: BrowserChoices): Promise<BrowserChoicesSaved> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.patch<BrowserChoicesSaved>(
    `/api/v1/computers/${computerId}/browser`,
    patch,
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/** One profile of a browser the person uses on their own machine. */
export interface BrowserSigninSource {
  browser: string;
  name: string;
  profile: string;
  profile_name: string;
}

/** Why a machine lists no browsers, or brought nothing in. */
export type BrowserSigninRefusal =
  | 'unavailable'
  | 'not_running'
  | 'not_kept'
  | 'not_found'
  | 'keychain'
  | 'low_memory'
  | 'failed';

export interface BrowserSigninSources {
  sources: BrowserSigninSource[];
  reason: BrowserSigninRefusal | null;
}

export interface BrowserSigninsBrought {
  done: boolean;
  count: number;
  skipped: number;
  reason: BrowserSigninRefusal | null;
}

/**
 * The browsers on the computer's machine whose sign-ins can be brought into
 * its own browser. A computer that is not running is not started to ask.
 */
export async function listBrowserSigninSources(computerId: string): Promise<BrowserSigninSources> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.get<BrowserSigninSources>(`/api/v1/computers/${computerId}/browser-signins/sources`);
  return data;
}

// The machine may wait on the person to let a Mac's keychain be read.
const BRING_SIGNINS_TIMEOUT_MS = 200000;

/** Bring one browser profile's sign-ins into the computer's browser, on the machine. */
export async function bringBrowserSignins(
  computerId: string,
  source: Pick<BrowserSigninSource, 'browser' | 'profile'>,
): Promise<BrowserSigninsBrought> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<BrowserSigninsBrought>(
    `/api/v1/computers/${computerId}/browser-signins/bring`,
    { browser: source.browser, profile: source.profile },
    { timeout: BRING_SIGNINS_TIMEOUT_MS },
  );
  return data;
}

/**
 * Turn the file backup of a machine the user brings on or off. Off keeps each
 * workspace's last backup but stops updating it. The server refuses a hosted
 * machine, which always backs up, with a 409 whose `detail` is its sentence.
 */
export async function setComputerFilesBackup(computerId: string, enabled: boolean): Promise<Computer> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.post<Computer>(
    `/api/v1/computers/${computerId}/files-backup`,
    { enabled },
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}

/**
 * Disk reading plus a per-workspace breakdown. On a running machine this
 * measures now (and the server stores the reading on the row); otherwise it
 * returns the last stored reading with no breakdown.
 */
export async function getComputerStorage(computerId: string): Promise<ComputerStorage> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.get<ComputerStorage>(`/api/v1/computers/${computerId}/storage`, {
    timeout: COMPUTER_STORAGE_TIMEOUT_MS,
  });
  return data;
}

/**
 * Subscribe to a computer's lifecycle status via SSE. Same frames, keepalive
 * and 600 s cap as the workspace channel, and the same best-effort contract:
 * resolves on a terminal status, the server's timeout, or an abort, and never
 * throws on a network error.
 *
 * This is the authoritative channel for every workspace on the machine: one
 * subscription answers for all of them, where the workspace channel would open
 * one connection per workspace to report the same transition. While a new
 * sandbox is built, frames also name its `stage`; a failed background start
 * ends on an `error` frame that carries the reason.
 */
export async function streamComputerEvents(
  computerId: string,
  onFrame: (frame: StatusFrame) => void,
  signal: AbortSignal,
): Promise<void> {
  if (!computerId) return;
  await streamStatusEvents(`/api/v1/computers/${computerId}/events`, onFrame, signal);
}

/** The key a user authorizes on their own machine. Minted on the first call. */
export async function getSshKey(): Promise<SshKeyResponse> {
  const { data } = await api.get<SshKeyResponse>('/api/v1/computers/ssh/key');
  return data;
}

// The server bounds its own dial; this only keeps a hung request from lingering.
const SSH_PROBE_TIMEOUT_MS = 60000;

/**
 * Connect to the machine once and report what is on it, without creating
 * anything. With `computerId`, one of the user's SSH computers reached again
 * by hand, the computer limit is not asked.
 */
export async function probeSsh(target: SshTarget, { computerId = null }: { computerId?: string | null } = {}): Promise<SshProbeResult> {
  const body = computerId ? { ...target, computer_id: computerId } : target;
  const { data } = await api.post<SshProbeResult>('/api/v1/computers/ssh/probe', body, {
    timeout: SSH_PROBE_TIMEOUT_MS,
  });
  return data;
}

/**
 * Start pairing a machine: the one-line command the user runs on it. With a
 * `computerId` the pairing reconnects that SSH computer rather than adding
 * one: it is not counted against the SSH limit, and the machine it reaches
 * keeps the computer's folder.
 */
export async function createSshPairing({ computerId }: { computerId?: string | null } = {}): Promise<SshPairing> {
  const url = '/api/v1/computers/ssh/pairings';
  const { data } = computerId
    ? await api.post<SshPairing>(url, { computer_id: computerId })
    : await api.post<SshPairing>(url);
  return data;
}

/** Where a pairing stands. A 404 means it expired, or never was this user's. */
export async function getSshPairing(token: string): Promise<SshPairingStatus> {
  const { data } = await api.get<SshPairingStatus>(
    `/api/v1/computers/ssh/pairings/${encodeURIComponent(token)}`,
  );
  return data;
}

/**
 * Try an address the user gave for a machine that checked in but could not be
 * reached on its own. The login and host keys are the ones the machine reported.
 */
export async function connectSshPairing(
  token: string,
  address: Pick<SshTarget, 'host' | 'port'>,
): Promise<SshPairingStatus> {
  const { data } = await api.post<SshPairingStatus>(
    `/api/v1/computers/ssh/pairings/${encodeURIComponent(token)}/connect`,
    address,
    { timeout: SSH_PROBE_TIMEOUT_MS },
  );
  return data;
}

/** Changes the limits named, which the machine takes before this answers with all of them. */
export async function setComputerLimits(computerId: string, limits: Partial<ComputerLimits>): Promise<ComputerLimits> {
  if (!computerId) throw new Error('Computer ID is required');
  const { data } = await api.patch<ComputerLimits>(
    `/api/v1/computers/${computerId}/ssh/limits`,
    limits,
    { timeout: COMPUTER_MUTATION_TIMEOUT_MS },
  );
  return data;
}
