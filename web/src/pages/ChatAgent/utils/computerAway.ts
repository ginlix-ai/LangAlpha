/**
 * A workspace's computer that did not answer, in this app's words.
 *
 * The server names the connect code wherever it reports one: on a failed
 * turn's `error` frame (`error_code`), on a file listing or read it answered
 * from the backup (`ReadFrom`), and on a 503 with no backup to stand in
 * (the `X-Computer-Unreachable` header). Its own sentence is English and
 * says nothing the machine's owner can act on, so the code is what is read,
 * and the machine is called what its owner calls it: "your Mac" for a Mac,
 * its name for any other.
 */
import type { useTranslation } from 'react-i18next';

import { isClientError } from '@/api/errors';
import type { Computer, Workspace, WorkspaceBackupFailing } from '@/types/api';

import { machineArtOf } from '../components/machineArt/machine';
import type { ReadFrom } from './api/readFrom';
import { ownConnection, type OwnMachineWay, type ShownAway } from './computerStatus';
import { underRemoteControl } from './underRemoteControl';

type Translate = ReturnType<typeof useTranslation>['t'];

/** Read lower-cased: the API client keys every response header that way. */
const UNREACHABLE_HEADER = 'x-computer-unreachable';
/** The service's own tunnel gateway. */
export const SERVICE_CODE = 'gateway_unreachable';
/** The machine's own tunnel was down: the one failure its connecting again is news after. */
export const NOT_CONNECTED_CODE = 'not_connected';

/** How often a view showing a machine that went away asks again, so it returns to live by itself. */
export const AWAY_REFETCH_MS = 15_000;

/** The queries polling for a computer. Held weakly, so an entry goes with its query. */
const polling = new WeakSet<object>();

/**
 * A query's refetch interval: asked again while it shows a computer that did
 * not answer, by its connect code. A poll that fails without a code (the
 * network, the edge, a 5xx) says nothing about the machine, so it keeps the
 * polling going; only an answer, a read or a 4xx, ends it.
 */
export function awayRefetch(
  query: { state: { error: unknown; data?: unknown } },
  code: string | null | undefined,
): number | false {
  const { error, data } = query.state;
  // Checked before the code, which a backup body kept from an earlier read
  // still carries: a 4xx is the server's answer about this file.
  if (error && isClientError(error)) {
    polling.delete(query);
    return false;
  }
  if (code) {
    polling.add(query);
    return AWAY_REFETCH_MS;
  }
  if (!error && data !== undefined) polling.delete(query);
  return polling.has(query) ? AWAY_REFETCH_MS : false;
}

export interface AwayMachine {
  /** A Mac the user brings, worded as "your Mac". */
  mac: boolean;
  /** Paired through the desktop app's Remote control; its helper runs under launchd, app open or not. */
  remoteControl: boolean;
  /** Its name, for any other machine; null when not known. */
  name: string | null;
}

const UNKNOWN_MACHINE: AwayMachine = { mac: false, remoteControl: false, name: null };

export function awayMachineOf(computer: Pick<Computer, 'kind' | 'name' | 'ssh'> | null | undefined): AwayMachine {
  if (!computer) return UNKNOWN_MACHINE;
  const art = machineArtOf(computer);
  const mac = art !== 'cloud' && art !== 'linux';
  return { mac, remoteControl: mac && underRemoteControl(computer.ssh), name: computer.name?.trim() || null };
}

/** The suffix of the key worded for this code and machine: `Service` for the
 *  service's own gateway, which nothing done to the machine fixes, else `Mac`,
 *  `Named`, or the unnamed one. */
function variant(code: string | undefined, machine: AwayMachine): 'Service' | 'Mac' | 'Named' | '' {
  if (code === SERVICE_CODE) return 'Service';
  if (machine.mac) return 'Mac';
  return machine.name ? 'Named' : '';
}

/** What a turn's card is titled when its machine answered but could not be set up to run it. */
export function notReadyTitle(t: Translate, machine: AwayMachine): string {
  return t(`chatView:chat.computerNotReady.title${variant(undefined, machine)}`, { name: machine.name });
}

/** A line about a turn that waits for `computer`, or waited (`chatView:computerWait`):
 *  the machine as its owner calls it, `name` when no list read holds it. */
export function waitText(
  t: Translate, key: string, code: string | undefined,
  computer: Computer | null | undefined, name?: string | null, values?: Record<string, string>,
): string {
  const machine = computer ? awayMachineOf(computer) : { ...UNKNOWN_MACHINE, name: name ?? null };
  return t(`chatView:computerWait.${key}${variant(code, machine)}`, { name: machine.name, ...values });
}

/** The connect code of a 503 refused because the computer did not answer; null for any other failure. */
export function unreachableCode(err: unknown): string | null {
  const response = (err as { response?: { status?: number; headers?: Record<string, unknown> } } | null)?.response;
  if (response?.status !== 503) return null;
  const code = response.headers?.[UNREACHABLE_HEADER];
  return typeof code === 'string' && code ? code : null;
}

/** The connect code of a read the backup answered because the computer did
 *  not; null for a live read, and for a stopped workspace's backup. */
export function backupCode(from: ReadFrom | undefined): string | null {
  return from?.kind === 'backup' ? from.unreachable : null;
}

/** What to tell someone whose request the computer could not take. */
export function awayRetryText(t: Translate, code: string, machine: AwayMachine): string {
  return t(`filePanel:away.retry${variant(code, machine)}`, { name: machine.name });
}

/** A request refused because the computer did not answer, in words; null for any other failure. */
export function awayRetryMessage(err: unknown, t: Translate, machine: AwayMachine): string | null {
  const code = unreachableCode(err);
  return code ? awayRetryText(t, code, machine) : null;
}

/**
 * The notice over files the panel shows from the backup while the computer
 * is away, naming the day the backup is of (`when`, empty when unknown).
 */
export function backupShownText(t: Translate, code: string, machine: AwayMachine, when = ''): string {
  return t(`filePanel:away.backup${variant(code, machine)}${when ? 'From' : ''}`, { name: machine.name, when });
}

/** The notice over a stopped computer's backup, which goes live when it starts. */
export function stoppedBackupText(t: Translate, machine: AwayMachine, when = ''): string {
  return t(`filePanel:away.stopped${machine.name ? 'Named' : ''}${when ? 'From' : ''}`, { name: machine.name, when });
}

/** Why routine backups fail; `filePanel:backupFailing.<reason>` words each. */
export type BackupFailure = WorkspaceBackupFailing['reason'];

/**
 * Routine backups failing, as the server reports it only when that is news.
 * A reason a newer server adds reads as `failed`, which has words here.
 */
export function failingBackup(
  ws: Pick<Workspace, 'files_backup_failing'> | null | undefined,
): { since: string; reason: BackupFailure } | null {
  const failing = ws?.files_backup_failing;
  if (!failing?.since) return null;
  const { reason } = failing;
  return { since: failing.since, reason: reason === 'result_too_large' || reason === 'unreachable' ? reason : 'failed' };
}

/**
 * How a machine that failed a turn stands since, where the server knows more
 * than the failure did: paired with another account, connected again, or
 * away since a time it can name, with why where its helper said more than
 * that it went quiet. Null for one dialed directly, whose status
 * is only its last dial's.
 */
export function unreachableNow(
  computer: Computer | null | undefined,
): { kind: 'elsewhere' } | { kind: 'back' } | { kind: 'away'; since: number; away: ShownAway | null; way: OwnMachineWay } | null {
  const connection = computer?.ssh?.tunnel ? ownConnection(computer) : null;
  if (!connection) return null;
  if (connection.elsewhere) return { kind: 'elsewhere' };
  if (connection.phase === 'up') return { kind: 'back' };
  const since = connection.since ? Date.parse(connection.since) : Number.NaN;
  return Number.isNaN(since) ? null : {
    kind: 'away', since, away: connection.away?.reason === 'silent' ? null : connection.away, way: connection.way,
  };
}

/**
 * A turn that ended because its computer did not answer: a headline naming
 * the machine and what brings it back. A Mac under Remote control comes back
 * once it is awake and online, the app open or not, so that is what it is told.
 */
export function unreachableTurnCopy(
  t: Translate, code: string | undefined, machine: AwayMachine,
): { title: string; detail: string } {
  const v = variant(code, machine);
  const title = t(`chatView:chat.computerUnreachable.title${v}`, { name: machine.name });
  if (v === 'Mac' && machine.remoteControl) return { title, detail: t('chatView:chat.computerUnreachable.remoteControl') };
  return { title, detail: t(`chatView:chat.computerUnreachable.check${v}`, { name: machine.name }) };
}
