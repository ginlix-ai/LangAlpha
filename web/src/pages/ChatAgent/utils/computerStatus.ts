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

import type { Computer, ComputerStatus } from '@/types/api';

import { providerConnects, providerManagesSpec } from '../components/providerUi';
import { AWAY, awayFromHealth, type ShownAway } from './computerHealth';

type Translate = ReturnType<typeof useTranslation>['t'];

/** How a status is drawn. `live` is the only one that animates. */
type Shape = 'live' | 'dot' | 'hollow' | 'icon';

export interface ComputerStatusUi {
  labelKey: string;
  /** English default, so a missing translation still reads as words. */
  fallback: string;
  shape: Shape;
  color: string;
  icon?: LucideIcon;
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
 * a start that reached it and failed there): connected or not, it stays
 * stopped until work starts it, so it is not offline and its failure, not a
 * connection line, says why.
 */
export function heldStopped(computer: Pick<Computer, 'kind' | 'status'> & { start_failure?: Computer['start_failure'] }): boolean {
  const code = computer.start_failure?.code;
  return statusIsConnection(computer) && computer.status === 'stopped' && !!code && !connectionExplains(code);
}

/**
 * Whether a machine shows its connection line (`ConnectionNote`), which then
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

/** How a machine the user brings is reached, which decides what brings it back. */
export type OwnMachineWay = 'remoteControl' | 'tunnel' | 'direct';

/** More unclean ends than this in a day is worth saying; one or two may be a force quit. */
const CRASHES_SHOWN_ABOVE = 3;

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
  /** Its tunnel is up now. Its status says so, except while held stopped, which stays stopped whatever its tunnel does. */
  tunnelUp: boolean;
  /** The helper's last word is a hello on that tunnel: what it said holds, and it answers an ask. */
  hello: boolean;
  /**
   * How many times its helper stopped unexpectedly in the last day, once that is worth
   * saying, while connected; null otherwise. Not a state of its connection,
   * since the helper restarts each time, so it is said in a note of its own.
   */
  crashes: number | null;
}

/** How a machine whose status is its connection stands, or null for any other machine. */
export function ownConnection(
  computer: Pick<Computer, 'kind' | 'status' | 'ssh' | 'start_failure' | 'stopped_at'>,
): OwnConnection | null {
  if (!statusIsConnection(computer)) return null;
  const { ssh } = computer;
  const phase = connectionLineShows(computer) ? PHASE_OF[computer.status as keyof typeof PHASE_OF] : null;
  const elsewhere = !!ssh?.paired_elsewhere;
  const away = phase === 'down' && !elsewhere ? awayFromHealth(ssh?.health) : null;
  const tunnelUp = !ownMachineOffline(computer) && (computer.status === 'running' || heldStopped(computer));
  const count = ssh?.health?.crashes_24h ?? 0;
  return {
    phase,
    // The helper also answers for Linux, where it was paired by hand: only a
    // Mac's runs inside the app, under Remote control.
    way: ssh?.helper && ssh.os === 'Darwin' ? 'remoteControl' : ssh?.tunnel ? 'tunnel' : 'direct',
    elsewhere,
    away,
    since: phase === 'down' ? away?.since || computer.stopped_at || null : null,
    tunnelUp,
    hello: tunnelUp && ssh?.health?.reason === 'connected',
    crashes: computer.status === 'running' && !elsewhere && count > CRASHES_SHOWN_ABOVE ? count : null,
  };
}

/** The table a kind's statuses are worded from. */
export function statusTableFor(computer: Pick<Computer, 'kind'>): Record<ComputerStatus, ComputerStatusUi> {
  return statusIsConnection(computer) ? OWN_MACHINE_STATUS_UI : COMPUTER_STATUS_UI;
}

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
 * helper said why as that reason ("Asleep" in place of "Disconnected").
 * No computer reads as moving.
 */
export function computerStatusUi(computer: StatusSubject | null | undefined): ComputerStatusUi {
  if (!computer) return UNKNOWN;
  if (isComputerPreparing(computer)) return statusIsConnection(computer) ? OWN_MACHINE_STATUS_UI.creating : PREPARING_UI;
  const away = ownConnection(computer)?.away;
  if (away) return AWAY[away.reason].badge;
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
