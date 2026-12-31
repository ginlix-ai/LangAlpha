/**
 * A failed start and its fixes, as the computer surfaces read them: whether
 * a row shows the failure, which fix it offers beside Start, how this client
 * can reconnect a machine, and a refused reinstall or reconnect in words.
 */
import type { useTranslation } from 'react-i18next';

import type { Computer, ComputerReconnectTarget, ComputerStartFailure, StartFailureRemedy } from '@/types/api';

import { apiErrorDetailMessage, apiErrorObject, apiErrorReason, apiErrorStatus } from '@/api/errors';
import { folderMarkedOwner } from '../utils/sshLimit';
import { connectionExplains, ownConnection, ownMachineOffline, statusIsConnection } from '../utils/computerStatus';
import type { MacTrouble } from '../utils/macTrouble';
import { underRemoteControl } from '../utils/underRemoteControl';
import { isWindows } from './machineArt/machine';
import { activeSpecChange } from './specChangeUi';

type Translate = ReturnType<typeof useTranslation>['t'];

/**
 * What every computer surface shows of a failed start: the failure, if any
 * is news, whether it is `stale` (kept, dimmed, while a new attempt runs),
 * and the fix offered beside it.
 */
export interface StartFailureView {
  failure: ComputerStartFailure | null;
  stale: boolean;
  remedy: StartFailureRemedy | null;
}

/**
 * The one reading of a failed start, or null where there is nothing to show.
 *
 * At rest (stopped, in error) the failure is news. While a new start or
 * connection runs it is kept, stale: the server holds it on the row until an
 * attempt succeeds, and dropping it as one begins, to put it back if that
 * fails too, would move everything under it twice. Running, or under a spec
 * change, it is no news; nor is a failure from before the machine paired
 * with another account, which it no longer explains.
 *
 * A machine whose status is its connection is never started, so a failure
 * to reach it says nothing its connection line does not, unless it needs a
 * repair or is in error. Any other failure (a use refused, a start that
 * reached it and failed there) holds it stopped however it connects, and is
 * the one line that says why. Reinstall, Reconnect and trying again are its
 * own; a computer in error is past them, as the routes take only a stopped
 * one, and no start is worth trying on one that is away. A machine that
 * paired again elsewhere, or that is away, needs no failed start to offer
 * Reconnect (`offlineReconnects`): Start alone cannot bring it back.
 */
export function startFailureView(computer: Computer): StartFailureView | null {
  const { status } = computer;
  const elsewhere = pairedElsewhere(computer);
  const attempting = status === 'starting' || status === 'stopping';
  const kept = computer.start_failure;
  let failure = kept
    && (status === 'stopped' || status === 'error' || attempting)
    && !activeSpecChange(computer)
    && (!elsewhere || kept.code === 'paired_elsewhere')
    ? kept
    : null;
  const connects = statusIsConnection(computer);
  if (failure && connects && failure.remedy === 'retry' && !elsewhere && status !== 'error' && connectionExplains(failure.code)) failure = null;
  const retriable = failure?.remedy !== 'retry'
    || (failure.code !== 'use_refused' && !(computer.ssh?.tunnel && computer.ssh.tunnel_connected !== true));
  const repair = connects && failure && retriable ? failure.remedy : null;
  const remedy = elsewhere && (status === 'stopped' || status === 'running') ? 'reconnect'
    : repair && (status === 'stopped' || attempting) ? repair
      : offlineReconnects(computer) ? 'reconnect' : null;
  if (!failure && !remedy) return null;
  return { failure, stale: !!failure && attempting, remedy };
}

/** What reconnecting the machine cannot mend: the service's own gateway being down, or an account that may not use it. */
const NOT_THE_MACHINES: ReadonlySet<string> = new Set(['gateway_unreachable', 'use_refused']);

/**
 * Whether a machine that is offline offers Reconnect, whose command puts back
 * a helper or tunnel that is broken or gone. The server cannot tell that from a
 * machine that is off, so both offer it. Not a Mac under Remote control, which
 * its app puts right. One dialed directly is offline only as its last dial
 * failed.
 */
function offlineReconnects(computer: Computer): boolean {
  const { ssh } = computer;
  const code = computer.start_failure?.code ?? '';
  if (!ssh || computer.status !== 'stopped' || underRemoteControl(ssh)
    || activeSpecChange(computer) || NOT_THE_MACHINES.has(code)) return false;
  return ssh.tunnel ? ownMachineOffline(computer) : connectionExplains(code);
}

/** Whether the machine paired again with another account, which only Reconnect undoes. */
export function pairedElsewhere(computer: Computer): boolean {
  return ownConnection(computer)?.elsewhere ?? false;
}

/** Failures of the pairing itself, which only the command makes anew. */
const NEEDS_COMMAND: ReadonlySet<string> = new Set(['auth_failed', 'host_key_mismatch']);

/** Whether starting things again on the PC may bring the computer back, by the program its setup left there. */
export function fixableOnPc(computer: Computer): boolean {
  return isWindows(computer.ssh) && ownMachineOffline(computer) && !pairedElsewhere(computer)
    && computer.ssh?.health?.reason !== 'removed' && !NEEDS_COMMAND.has(computer.start_failure?.code ?? '');
}

/**
 * The fix a surface offers for a failed start or a lost machine. On the PC
 * this app runs on, the shell's own notice (`here`, what it says is wrong)
 * carries the fix, as it does on a Mac, until a restart did not hold: then
 * setting it up again is what is left.
 */
export function remedyShown(computer: Computer, here: MacTrouble | null): StartFailureRemedy | null {
  if (here && here !== 'keepsStopping' && fixableOnPc(computer)) return null;
  return startFailureView(computer)?.remedy ?? null;
}

/**
 * Whether *b* is the login *a* named, key and all: a refusal answers for the
 * target it was sent with, and a new one on the same host (another user or
 * port) is asked afresh rather than moved to on the old one's answer.
 */
export function sameReconnectTarget(a: ComputerReconnectTarget, b: ComputerReconnectTarget): boolean {
  return (
    a.host === b.host
    && a.port === b.port
    && a.username === b.username
    && (a.tunnel_id ?? null) === (b.tunnel_id ?? null)
    && a.host_key === b.host_key
  );
}

/** The folder a reinstall offers in place of `root`: beside it, with a suffix. */
export function suggestedNewFolder(root: string): string {
  const trimmed = root.replace(/\/+$/, '');
  return trimmed ? `${trimmed}-2` : '';
}

/**
 * How this client can reconnect the computer: by the SSH command, by pairing
 * a Linux machine's helper again with that command's URL (the command itself
 * sets up the pairing script's own tunnel, which needs an SSH server), by
 * remote control of the Mac or PC the app runs on, or not here (`elsewhere`:
 * a helper's Mac from where the helper cannot be paired; `otherMac`: this Mac
 * is already another computer, whose helper pairing it here would take away).
 * A PC has its command wherever the app cannot pair it.
 */
export type ReconnectWay = 'ssh' | 'helper' | 'thisMac' | 'elsewhere' | 'otherMac';

/** The machine whose remote control this app can pair, or null in a browser and in an app that cannot. */
export type PairsHere = 'mac' | 'pc' | null;

export function reconnectWay(computer: Pick<Computer, 'ssh'>, thisMacIs: string | null, pairs: PairsHere): ReconnectWay {
  if (pairs === 'pc' && !thisMacIs && isWindows(computer.ssh)) return 'thisMac';
  if (computer.ssh?.helper && computer.ssh.os === 'Linux') return 'helper';
  if (!underRemoteControl(computer.ssh)) return 'ssh';
  if (pairs !== 'mac') return 'elsewhere';
  return thisMacIs ? 'otherMac' : 'thisMac';
}

/**
 * A refused reinstall or reconnect, in this app's words for the refusals the
 * routes name, else the server's own sentence. A folder another computer
 * holds also says whose, so the dialog can offer to take it.
 */
export interface RestartRefusal {
  message: string;
  /** On `folder_marked`: the computer whose folder it is, which a retry may take it from. */
  takeOver: string | null;
  /** On `different_machine`: the machine holds nothing of the computer, which a retry may move there. */
  moveTo?: boolean;
}

/** `action` names what was refused, for the line a refusal with no words of its own gets. */
export function restartRefusal(err: unknown, t: Translate, action: 'reinstall' | 'reconnect'): RestartRefusal {
  const takeOver = folderMarkedOwner(err);
  if (takeOver) {
    return {
      takeOver,
      message: t(
        'computer.restartRefused.folderMarked',
        'That folder is another computer\'s, possibly one from another {{brand}} account or server.',
      ),
    };
  }
  const server = apiErrorDetailMessage(err, t);
  switch (apiErrorObject(err)?.code) {
    case 'folder_owned':
      // The server's sentence names the computer, which only it knows.
      return {
        takeOver: null,
        message: server ?? t('computer.restartRefused.folderOwned', 'Another of your computers works in that folder. Remove it to free the folder.'),
      };
    // Only a machine on its way in or out: the server repairs a running one itself.
    case 'not_stopped':
      return { takeOver: null, message: t('computer.restartRefused.notStopped', 'This computer is connecting or disconnecting. Try again in a moment.') };
    case 'spec_in_progress':
      return { takeOver: null, message: t('computer.restartRefused.specInProgress', 'A spec change is running on this computer. Try again once it finishes.') };
    case 'different_machine':
      // The dialog words it, since it names the computer and the machine.
      return { takeOver: null, moveTo: true, message: server ?? '' };
  }
  if (server) return { takeOver: null, message: server };
  if (apiErrorStatus(err) === 503) {
    return { takeOver: null, message: t('computer.restartRefused.unanswered', "The machine didn't answer. Check that it's on and connected, then try again.") };
  }
  const reason = apiErrorReason(err, t);
  if (reason) return { takeOver: null, message: reason };
  return {
    takeOver: null,
    message: action === 'reinstall'
      ? t('computer.restartRefused.reinstallFailed', "Couldn't reinstall this computer. Try again.")
      : t('computer.restartRefused.reconnectFailed', "Couldn't reconnect this computer. Try again."),
  };
}
