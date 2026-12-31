/**
 * The computer-status vocabulary: the tables and the predicates over them.
 *
 * A machine's lifecycle is its own vocabulary, shorter than the provider's
 * sandbox states and longer than a task's, so it gets its own table rather
 * than an override on someone else's. Every surface that shows whether a
 * machine is up reads this file, so the ladder is stated once; the renderer
 * is `ComputerStatusIndicator`.
 *
 * One status, two sets of words. A hosted machine runs or stops because
 * someone started or stopped it. A machine the user brings over SSH is never
 * started or stopped by the app: the server writes its status from the
 * connection, so the same values read as connected and disconnected there.
 * Surfaces pass the computer, not its status, so none can word one in the
 * other's terms.
 */
import { AlertCircle, CircleSlash } from 'lucide-react';
import type { LucideIcon } from 'lucide-react';
import type { useTranslation } from 'react-i18next';

import { WifiAlert, WifiWeak } from '@/components/icons/wifi';
import type { Computer, ComputerSshHealth, ComputerStatus, HealthReason, HelperCheck } from '@/types/api';

import { underRemoteControl } from './underRemoteControl';
import { providerConnects, providerManagesSpec } from '../components/providerUi';

type Translate = ReturnType<typeof useTranslation>['t'];

/** How a status is drawn. `live` is the only one that animates. */
type Shape = 'live' | 'dot' | 'hollow' | 'icon';

export interface ComputerStatusUi {
  labelKey: string;
  /** English default, so a missing translation still reads as words. */
  fallback: string;
  shape: Shape;
  color: string;
  /** The words take the glyph's color, for a state that asks to be acted on. */
  tinted?: true;
  icon?: LucideIcon;
  /** The least it is drawn at, for an icon whose parts run together any smaller. */
  iconMin?: number;
}

/**
 * Status to glyph + copy. Keyed by the status union, so adding a state to it
 * forces a row here and the two locale keys the row names. Unrecognized wire
 * values fail safe to `live`: a status this build has not heard of is one the
 * machine is presumably moving through, and showing it as settled would offer
 * a Start on a running box.
 */
export const COMPUTER_STATUS_UI: Record<ComputerStatus, ComputerStatusUi> = {
  creating: {
    labelKey: 'computer.statusCreating',
    fallback: 'Creating',
    shape: 'live',
    color: 'var(--color-accent-primary)',
  },
  starting: {
    labelKey: 'computer.statusStarting',
    fallback: 'Starting',
    shape: 'live',
    color: 'var(--color-accent-primary)',
  },
  running: {
    labelKey: 'computer.statusRunning',
    fallback: 'Running',
    shape: 'dot',
    color: 'var(--color-profit)',
  },
  stopping: {
    labelKey: 'computer.statusStopping',
    fallback: 'Stopping',
    shape: 'live',
    color: 'var(--color-accent-primary)',
  },
  stopped: {
    labelKey: 'computer.statusStopped',
    fallback: 'Stopped',
    shape: 'hollow',
    color: 'var(--color-text-tertiary)',
  },
  error: {
    labelKey: 'computer.statusError',
    fallback: 'Error',
    shape: 'icon',
    // The danger token, not --color-loss: that one belongs to market P&L.
    color: 'var(--color-icon-danger)',
    icon: AlertCircle,
  },
  deleted: {
    labelKey: 'computer.statusDeleted',
    fallback: 'Deleted',
    shape: 'icon',
    color: 'var(--color-text-tertiary)',
    icon: CircleSlash,
  },
};

/**
 * The same statuses for a machine whose status is its connection
 * ({@link statusIsConnection}). Shapes match the hosted table, so a dot means
 * the machine can be used in either.
 */
export const OWN_MACHINE_STATUS_UI: Record<ComputerStatus, ComputerStatusUi> = {
  creating: {
    labelKey: 'computer.statusSettingUp',
    fallback: 'Setting up',
    shape: 'live',
    color: 'var(--color-accent-primary)',
  },
  starting: {
    labelKey: 'computer.statusConnecting',
    fallback: 'Connecting',
    shape: 'live',
    color: 'var(--color-accent-primary)',
  },
  running: {
    labelKey: 'computer.statusConnected',
    fallback: 'Connected',
    shape: 'dot',
    color: 'var(--color-profit)',
  },
  stopping: {
    labelKey: 'computer.statusDisconnecting',
    fallback: 'Disconnecting',
    shape: 'live',
    color: 'var(--color-accent-primary)',
  },
  stopped: {
    labelKey: 'computer.statusDisconnected',
    fallback: 'Disconnected',
    shape: 'hollow',
    color: 'var(--color-text-tertiary)',
  },
  error: COMPUTER_STATUS_UI.error,
  deleted: COMPUTER_STATUS_UI.deleted,
};

/** Why a machine is away, as the app shows it: every reason but a hello. */
export type AwayReason = Exclude<HealthReason, 'connected'>;

const OFF = 'var(--color-text-tertiary)';
const DANGER = 'var(--color-icon-danger)';

/**
 * A disconnected machine whose helper said why, drawn as that reason in
 * place of Disconnected. The hollow, live and alert shapes match the hosted
 * table's, so the glyph still says whether the machine can be used and
 * whether it is coming back by itself.
 */
export const AWAY_STATUS_UI: Record<AwayReason, ComputerStatusUi> = {
  asleep: { labelKey: 'computer.health.label.asleep', fallback: 'Asleep', shape: 'hollow', color: OFF },
  shut_down: { labelKey: 'computer.health.label.shut_down', fallback: 'Shut down', shape: 'hollow', color: OFF },
  // Also a Mac that shut down: macOS tells the helper no cause.
  stopped: { labelKey: 'computer.health.label.stopped', fallback: 'Helper stopped', shape: 'hollow', color: OFF },
  silent: { labelKey: 'computer.health.label.silent', fallback: 'Offline', shape: 'hollow', color: OFF },
  updating: { labelKey: 'computer.health.label.updating', fallback: 'Updating', shape: 'live', color: 'var(--color-accent-primary)' },
  removed: { labelKey: 'computer.health.label.removed', fallback: 'Helper removed', shape: 'icon', color: OFF, icon: CircleSlash },
  blocked: { labelKey: 'computer.health.label.blocked', fallback: 'Blocked', shape: 'icon', color: DANGER, icon: AlertCircle },
  failing: { labelKey: 'computer.health.label.failing', fallback: "Can't connect", shape: 'icon', color: DANGER, icon: AlertCircle },
};

export const AWAY_REASONS = Object.keys(AWAY_STATUS_UI) as readonly AwayReason[];

function isAwayReason(reason: string): reason is AwayReason {
  return Object.hasOwn(AWAY_STATUS_UI, reason);
}

/**
 * What a computer's status is read with: the kind picks the words,
 * `provider_ref` tells a first build apart, and on a machine the user brings
 * `ssh` and `start_failure` say why it is disconnected.
 */
export type StatusSubject = Pick<Computer, 'kind' | 'status' | 'provider_ref' | 'ssh' | 'start_failure'>;

/**
 * Whether this computer's status is its connection: a machine the user
 * brings over SSH (a Mac under Remote control included), which the app never
 * starts or stops, so nothing offers Start or Stop for it.
 */
export function statusIsConnection(computer: Pick<Computer, 'kind'>): boolean {
  return providerConnects(computer.kind);
}

/**
 * The failed starts a machine's connection explains: it did not answer, or
 * its tunnel or the service's gateway was down. The server brings a machine
 * stopped with one back once it connects (`RETURNS_WITH_CONNECTION`), so its
 * connection line says all there is.
 */
const CONNECTION_FAILURES: ReadonlySet<string> = new Set(['unreachable', 'timeout', 'not_connected', 'gateway_unreachable']);

/** Whether a failed start is one the machine's connection explains. */
export function connectionExplains(code: string): boolean {
  return CONNECTION_FAILURES.has(code);
}

/**
 * Whether a machine whose status is its connection is held stopped by a
 * failure its connection does not explain (a repair it needs, a use refused,
 * a start that reached it and failed there): connected, it stays stopped
 * until work starts it (the last of those the server also retries while the
 * machine stays connected, waiting longer after each failure), so it is not
 * offline and its failure, not a connection line, says why.
 */
export function heldStopped(computer: Pick<Computer, 'kind' | 'status'> & { start_failure?: Computer['start_failure'] }): boolean {
  const code = computer.start_failure?.code;
  return statusIsConnection(computer) && computer.status === 'stopped' && !!code && !connectionExplains(code);
}

/** The failed starts of a machine that was reached, and on which Python could not be set up. */
const SETUP_FAILURES: ReadonlySet<string> = new Set(['install_failed', 'runtime_unavailable']);

/** Whether a failed start is one that reached the machine and could not set Python up there. */
export function setupFailed(code: string): boolean {
  return SETUP_FAILURES.has(code);
}

/**
 * Whether a machine shows its connection line (`ConnectionNotes`), which then
 * announces the connection for its surface: settled or moving, unless held
 * stopped, since a failure its connection does not explain is its line.
 */
export function connectionLineShows(computer: Pick<Computer, 'kind' | 'status'> & { start_failure?: Computer['start_failure'] }): boolean {
  return statusIsConnection(computer)
    && !heldStopped(computer)
    && ['running', 'stopped', 'starting', 'stopping'].includes(computer.status);
}

/** Where a machine's connection is, as its line words it. */
export type ConnectionPhase = 'up' | 'down' | 'connecting' | 'disconnecting';

export const CONNECTION_PHASES: readonly ConnectionPhase[] = ['up', 'down', 'connecting', 'disconnecting'];

/** The statuses a connection line shows (`connectionLineShows`), each as its phase. */
const PHASE_OF: Record<'running' | 'stopped' | 'starting' | 'stopping', ConnectionPhase> = {
  running: 'up',
  stopped: 'down',
  starting: 'connecting',
  stopping: 'disconnecting',
};

/**
 * How a machine the user brings is reached, which decides what brings it back
 * and what its owner is told to run: a Mac's helper under Remote control, a
 * helper paired by hand, the pairing script's tunnel, or a dial straight to
 * its SSH server.
 */
export type OwnMachineWay = 'remoteControl' | 'helper' | 'script' | 'direct';

/**
 * As the server tells a helper's tunnel from a script's (`tunnel_health.away`):
 * its helper named its version, or its pairing recorded a helper. Only a
 * Mac's helper runs inside the app, under Remote control; the server reads it
 * the same way (`is_mac_under_remote_control`), and every pairing that
 * records `helper` records the system too.
 */
function wayOf(ssh: Computer['ssh']): OwnMachineWay {
  if (underRemoteControl(ssh)) return 'remoteControl';
  if (!ssh?.tunnel) return 'direct';
  return ssh.helper || ssh.health?.helper_version ? 'helper' : 'script';
}

/**
 * What the helper said of being away. A failing report says why where it
 * can: the first check that failed, or every way to the connection server that
 * did, each having its own fix; else its last error.
 */
export type ShownAway =
  | { reason: Exclude<AwayReason, 'failing'>; since: string | null }
  | { reason: 'failing'; since: string | null; why: { checks: HelperCheck[] } | { error: string } | null };

/** The reasons whose detail is the helper's failure report, with the checks it ran. */
const REPORTS: ReadonlySet<string> = new Set<AwayReason>(['blocked', 'failing']);

/** The checks of a way to the connection server: direct SSH's two, then the one tried when it fails. */
const ROUTES: ReadonlySet<string> = new Set(['dns_gateway', 'tcp_gateway', 'wss_gateway']);

/**
 * The checks of the failure report a health stands for; null for any other
 * reason, whose detail may still hold an older report's. The server sends a
 * blocked or failing reason only while the tunnel is down.
 */
export function reportedChecks(health: ComputerSshHealth | null | undefined): HelperCheck[] | null {
  return health && REPORTS.has(health.reason) ? health.detail.checks ?? null : null;
}

/**
 * What the helper said of being away, or null for a reason that says
 * nothing more than disconnected (`connected`, or one this build does not
 * know). Whether the machine is away at all is its status's to say.
 */
export function awayFromHealth(health: ComputerSshHealth | null | undefined): ShownAway | null {
  if (!health || !isAwayReason(health.reason)) return null;
  const since = health.since ?? null;
  if (health.reason !== 'failing') return { reason: health.reason, since };
  const failed = reportedChecks(health)?.filter((c) => !c.ok) ?? [];
  const checks = failed.length && ROUTES.has(failed[0].name) ? failed.filter((c) => ROUTES.has(c.name)) : failed.slice(0, 1);
  const error = health.detail.last_error;
  return { reason: 'failing', since, why: checks.length ? { checks } : error ? { error } : null };
}

/**
 * Whether a Mac stays awake on power, as its owner chose. `unoffered` where
 * no helper is there to hear it: only a Mac's helper keeps it awake, reached
 * through its tunnel, once it has said hello there (every helper that keeps a
 * Mac awake names its version in one) and while it runs, so not while it is
 * stopped or removed. An asleep one keeps the offer, since keeping it awake
 * is the fix, and so does a remote-control Mac whose health is not known. One too old to speak to the server can't hear it either, and a
 * server that leaves the choice out can't store an answer.
 */
export type KeepAwake = 'unoffered' | 'unasked' | 'on' | 'off';

/** More unclean ends than this in a day is worth saying; one or two may be a force quit. */
const CRASHES_SHOWN_ABOVE = 3;

/** The server stops counting a helper's unclean ends at this many. */
const CRASHES_COUNTED_UP_TO = 10;

/** Fewer drops than this in a day are any laptop's: a train, a lift, a router. */
const DROPS_SHOWN_FROM = 5;

/** The server stops counting drops at this many. */
const DROPS_COUNTED_UP_TO = 50;

const NETWORK_STATUS_UI: Record<NetworkTrouble['kind'], ComputerStatusUi> = {
  slow: { labelKey: 'computer.health.networkSlowShort', fallback: 'Slow connection', shape: 'icon', icon: WifiWeak, iconMin: 14, color: 'var(--color-warning)', tinted: true },
  drops: { labelKey: 'computer.health.networkDropsShort', fallback: 'Unstable connection', shape: 'icon', icon: WifiAlert, iconMin: 14, color: 'var(--color-warning)', tinted: true },
};

/** What is wrong with the network of a machine that is connected: slow now, or lost again and again. */
export type NetworkTrouble = { kind: 'slow' } | { kind: 'drops'; count: number; capped: boolean };

/** What the program holding a machine's tunnel said of itself; a tunnel script says nothing, so every field is empty. */
export interface HelperReading {
  version: string | null;
  /** The transport its hello named, while that hello holds. */
  transport: string | null;
  /** Connected but too old to say why it goes away, keep the machine awake or run diagnostics. */
  outdated: boolean;
  /**
   * How many times it stopped unexpectedly in the last day, once that is
   * worth saying, while connected; `capped` where the server stopped
   * counting, so there may be more. Not a state of the connection, since the
   * helper restarts each time, so it is said in a note of its own.
   */
  crashes: { count: number; capped: boolean } | null;
  /** Said while connected, as `crashes` is: the machine is back from each drop, and only its owner can mend its network. */
  network: NetworkTrouble | null;
  /** The checks of its failure report, while it can't connect. */
  reportedChecks: HelperCheck[] | null;
  /** When it last sent a failure report. */
  reportedAt: string | null;
}

/** One reading of a machine whose status is its connection, for every surface that shows it. */
export interface OwnConnection {
  /** The phase its connection line reads as; null where no line shows (preparing, an error, held stopped). */
  phase: ConnectionPhase | null;
  way: OwnMachineWay;
  /** Paired again elsewhere, as with another account or server: its own words and fix. */
  elsewhere: boolean;
  /** Why it is disconnected, as its helper said; null where its status says it all. */
  away: ShownAway | null;
  /** Since when it is down: when its helper said so, else when it disconnected. */
  since: string | null;
  /** The helper's last word is a hello on the live tunnel: what it said holds, and it answers an ask. */
  hello: boolean;
  /** Its tunnel's holder, on a machine that connects out through one; null for a machine dialed directly. */
  helper: HelperReading | null;
  keepAwake: KeepAwake;
}

/** The notes that say a machine's connection in full, in the order they show. */
export type ConnectionNotice = 'line' | 'network' | 'outdated' | 'crashes';

/** Which of a machine's connection notes apply now, in order. */
export function connectionNotices(connection: OwnConnection | null): ConnectionNotice[] {
  if (!connection) return [];
  const notices: ConnectionNotice[] = [];
  if (connection.phase) notices.push('line');
  if (connection.helper?.network) notices.push('network');
  if (connection.helper?.outdated) notices.push('outdated');
  if (connection.helper?.crashes) notices.push('crashes');
  return notices;
}

type ConnectionSubject = Pick<Computer, 'kind' | 'status' | 'ssh' | 'start_failure' | 'stopped_at'>;

/** A helper that is not running hears no choice. */
const HELPER_GONE: ReadonlySet<string> = new Set<HealthReason>(['stopped', 'removed']);

function keepAwakeOf(ssh: NonNullable<Computer['ssh']>): KeepAwake {
  const health = ssh.health ?? null;
  // No health is not known to be unheard: a tunnel lookup that failed for a
  // moment reads none, and a create asks its question only once.
  const heard = health
    ? !!health.helper_version && !HELPER_GONE.has(health.reason)
    : !!ssh.helper;
  const offered = ssh.tunnel
    && ssh.os === 'Darwin'
    && ssh.keep_awake !== undefined
    && !ssh.helper_outdated
    && heard;
  if (!offered) return 'unoffered';
  return ssh.keep_awake == null ? 'unasked' : ssh.keep_awake ? 'on' : 'off';
}

/**
 * What a Linux machine's owner is shown about helper updates: the `switch`
 * for one the server updates, the `command` for a packaged one once it is
 * behind. Known without the helper's word, so it stays while that is missing.
 */
export function helperUpdatesOf(ssh: Computer['ssh']): 'switch' | 'command' | null {
  if (ssh?.helper_install === 'standalone') return 'switch';
  return ssh?.helper_install === 'package' && ssh.helper_newer ? 'command' : null;
}

function networkTrouble(health: ComputerSshHealth | null): NetworkTrouble | null {
  if (health?.slow) return { kind: 'slow' };
  const count = health?.drops_24h ?? 0;
  return count >= DROPS_SHOWN_FROM ? { kind: 'drops', count, capped: count >= DROPS_COUNTED_UP_TO } : null;
}

function helperOf(computer: ConnectionSubject, hello: boolean): HelperReading | null {
  const { ssh } = computer;
  if (!ssh?.tunnel) return null;
  const health = ssh.health ?? null;
  const count = health?.crashes_24h ?? 0;
  return {
    version: health?.helper_version ?? null,
    transport: hello ? health?.detail.transport || null : null,
    outdated: !!ssh.helper_outdated,
    crashes: computer.status === 'running' && count > CRASHES_SHOWN_ABOVE
      ? { count, capped: count >= CRASHES_COUNTED_UP_TO }
      : null,
    network: computer.status === 'running' ? networkTrouble(health) : null,
    reportedChecks: reportedChecks(health),
    reportedAt: health?.reported_at ?? null,
  };
}

/**
 * How a machine whose status is its connection stands, or null for any other
 * machine. The server keeps a helper's word to its state: a hello only while
 * the tunnel is live, a reason for being away only while it is down, and
 * none at all while the machine is paired elsewhere.
 */
export function ownConnection(computer: ConnectionSubject): OwnConnection | null {
  if (!statusIsConnection(computer)) return null;
  const { ssh } = computer;
  const phase = connectionLineShows(computer) ? PHASE_OF[computer.status as keyof typeof PHASE_OF] : null;
  const away = phase === 'down' ? awayFromHealth(ssh?.health) : null;
  const hello = ssh?.health?.reason === 'connected';
  return {
    phase,
    way: wayOf(ssh),
    elsewhere: !!ssh?.paired_elsewhere,
    away,
    since: phase === 'down' ? away?.since || computer.stopped_at || null : null,
    hello,
    helper: helperOf(computer, hello),
    keepAwake: ssh ? keepAwakeOf(ssh) : 'unoffered',
  };
}

/** The table a kind's statuses are worded from. */
export function statusTableFor(computer: Pick<Computer, 'kind'>): Record<ComputerStatus, ComputerStatusUi> {
  return statusIsConnection(computer) ? OWN_MACHINE_STATUS_UI : COMPUTER_STATUS_UI;
}

/** Connected, and held stopped because Python could not be set up on it: Disconnected would send its owner to the wrong place. */
const NOT_READY_UI: ComputerStatusUi = {
  labelKey: 'computer.statusNotReady',
  fallback: 'Not ready',
  shape: 'hollow',
  color: 'var(--color-text-tertiary)',
};

const UNKNOWN: ComputerStatusUi = {
  labelKey: 'computer.statusUpdating',
  fallback: 'Updating',
  shape: 'live',
  color: 'var(--color-accent-primary)',
};

function isKnownStatus(status: string): status is ComputerStatus {
  return status in COMPUTER_STATUS_UI;
}

/**
 * How a computer's state is drawn and worded: its first build as one state,
 * else its status in its kind's words, and a disconnected machine whose
 * helper said why as that reason ("Asleep" in place of "Disconnected"), one
 * that is reached but could not be set up as not ready, and a connected one on
 * a poor network as that.
 * No computer reads as moving.
 */
export function computerStatusUi(computer: StatusSubject | null | undefined): ComputerStatusUi {
  if (!computer) return UNKNOWN;
  if (isComputerPreparing(computer)) return statusIsConnection(computer) ? OWN_MACHINE_STATUS_UI.creating : PREPARING_UI;
  const own = ownConnection(computer);
  const away = own?.away;
  if (away) return AWAY_STATUS_UI[away.reason];
  if (heldStopped(computer) && setupFailed(computer.start_failure?.code ?? '') && !ownMachineOffline(computer)) return NOT_READY_UI;
  if (own?.helper?.network) return NETWORK_STATUS_UI[own.helper.network.kind];
  return isKnownStatus(computer.status) ? statusTableFor(computer)[computer.status] : UNKNOWN;
}

/** Statuses the backend's status stream closes on. */
const TERMINAL_STATUSES = new Set(['running', 'error', 'deleted']);

export function isComputerStatusTerminal(status: string | undefined | null): boolean {
  return !!status && TERMINAL_STATUSES.has(status);
}

/**
 * Statuses that move on without anyone acting. These are the ones worth
 * holding a status stream open for. A stopped machine only leaves that state
 * because a user starts it, and that action opens the stream itself.
 * 'creating' is brief, since the create request claims the row for its start
 * at once, but a new machine's preparation can be watched from it.
 */
const TRANSITIONAL_STATUSES = new Set(['creating', 'starting', 'stopping']);

/**
 * A machine nobody should start or stop yet: one moving between states, or
 * in a status this build has not heard of, which `computerStatusUi` already
 * draws as moving, since it may be a running box.
 */
export function isComputerInMotion(status: string | undefined | null): boolean {
  return !status || !isKnownStatus(status) || TRANSITIONAL_STATUSES.has(status);
}

export function isComputerStatusTransitional(status: string | undefined | null): boolean {
  return !!status && TRANSITIONAL_STATUSES.has(status);
}

/**
 * A machine whose first sandbox is being built: a new computer, or a primary
 * on its first start. It has never had a sandbox, which is what tells this
 * apart from an ordinary restart. No workspace can be put on it until it is
 * ready, and the server refuses one with a 409.
 */
export function isComputerPreparing(
  computer: Pick<Computer, 'status' | 'provider_ref'> | null | undefined,
): boolean {
  return !!computer
    && (computer.status === 'creating' || computer.status === 'starting')
    && !computer.provider_ref;
}

/** The user's machines, without a removed one the list may still carry for a moment. */
export function liveComputers<C extends Pick<Computer, 'status'>>(computers: readonly C[] | null | undefined): C[] {
  return (computers ?? []).filter((c) => c.status !== 'deleted');
}

/**
 * Whether a workspace can be put on this machine now, by creating one there
 * or moving one to it: still the user's, able to start, and past its first build.
 */
export function takesWorkspaces(computer: Pick<Computer, 'status' | 'provider_ref'>): boolean {
  return computer.status !== 'deleted' && computer.status !== 'error' && !isComputerPreparing(computer);
}

/**
 * A machine the user brings through a tunnel that is not connected now:
 * disconnected, or on its way in or out. Nothing can be laid on it, Home
 * included, until it connects again. A machine the server dials directly is
 * never offline here: its status is only the last dial's, and the server
 * dials it again for whatever is asked of it. A held machine's status stays
 * stopped whatever its tunnel does, so its tunnel's own state is read instead.
 */
export function ownMachineOffline(
  computer: Pick<Computer, 'kind' | 'status' | 'ssh'> & { start_failure?: Computer['start_failure'] },
): boolean {
  if (!statusIsConnection(computer) || !computer.ssh?.tunnel) return false;
  if (heldStopped(computer)) return computer.ssh.tunnel_connected !== true;
  return ['stopped', 'starting', 'stopping'].includes(computer.status);
}

/**
 * Whether a computer can hold Home now, as every surface that offers it Home
 * reads it (Make primary, and where Home goes when its computer is removed).
 * `held` is what the user can only wait out: a tunneled machine that is not
 * connected has nowhere for Home's files to land, and one that can't take workspaces
 * has none either; unreachable is named first, whatever else holds it.
 * `backupOff` is what the user can change: Home would live only on that disk,
 * which Make primary offers to fix by turning backup on first.
 */
export interface HomeEligibility {
  held: 'unreachable' | 'notReady' | null;
  backupOff: boolean;
  /** It can hold Home as it stands. */
  ok: boolean;
}

export function homeEligibility(
  computer: Pick<Computer, 'kind' | 'status' | 'provider_ref' | 'ssh' | 'files_backup'> & { start_failure?: Computer['start_failure'] },
): HomeEligibility {
  const held = ownMachineOffline(computer) ? 'unreachable' : takesWorkspaces(computer) ? null : 'notReady';
  // Only a machine the user brings can turn backup off.
  const backupOff = computer.files_backup === false;
  return { held, backupOff, ok: !held && !backupOff };
}

export const PREPARING_UI: ComputerStatusUi = {
  labelKey: 'computer.statusPreparing',
  fallback: 'Preparing',
  shape: 'live',
  color: 'var(--color-accent-primary)',
};

/** The build steps of a new computer, in the order the server runs them. */
const PREPARE_STAGES = [
  { stage: 'sandbox', labelKey: 'computer.prepare.sandbox', fallback: 'Creating the sandbox' },
  { stage: 'tools', labelKey: 'computer.prepare.tools', fallback: 'Installing tools' },
  { stage: 'finishing', labelKey: 'computer.prepare.finishing', fallback: 'Finishing setup' },
] as const;

/** A stage's place in the build, or -1 for one this build does not know. */
export function prepareStageIndex(stage: string | undefined | null): number {
  return PREPARE_STAGES.findIndex((s) => s.stage === stage);
}

/**
 * "Creating the sandbox (1 of 3)". No stage yet reads as the first step: the
 * build always opens with it, and its frame is published as the start claims
 * the row, usually before anyone is listening. A stage this build does not
 * know has no place to count from, so it gets no step and the plain label stands.
 */
export function prepareStepLabel(
  t: Translate,
  stage: string | undefined | null,
  kind?: Computer['kind'],
): string | null {
  const index = stage == null ? 0 : prepareStageIndex(stage);
  if (index < 0) return null;
  const step = PREPARE_STAGES[index];
  // A whole machine (one the user brings, or the server's own) has no
  // sandbox made for it: its first step lays out the folder and installs the
  // runtime there.
  const label =
    kind != null && !providerManagesSpec(kind) && step.stage === 'sandbox'
      ? t('computer.prepare.runtime', 'Installing the runtime')
      : t(step.labelKey, step.fallback);
  return t('computer.prepare.step', '{{step}} ({{index}} of {{total}})', {
    step: label,
    index: index + 1,
    total: PREPARE_STAGES.length,
  });
}
