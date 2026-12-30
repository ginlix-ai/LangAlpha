/**
 * Pair an SSH computer's machine again after a start that could not reach it
 * or log in: the same one-line command a new machine runs, minted for this
 * computer, its URL handed to the helper's own `pair` on a Linux machine the
 * helper serves, or on a Mac the desktop app answers for, remote control again.
 * The computer keeps its name, folder and workspaces; only how it is reached
 * changes, and it starts once the server accepts the new connection.
 *
 * A Windows PC that went offline is offered its fix first, with the command,
 * or in the app on that PC setting it up again, one step away.
 *
 * A Mac's helper can only be paired from the app on a Mac, so anywhere else
 * this says where to go instead. Opened over the Computers dialog, which owns
 * the request; mounted only while open.
 */
import { useId, useState } from 'react';

import { Button } from '@/components/ui/button';
import { ModalShell } from '@/components/ui/ModalShell';
import { appOnPc, canAddThisMac } from '@/lib/desktop';
import { useHereT } from '@/lib/hereT';
import type { Computer, ComputerReconnectTarget } from '@/types/api';

import type { ReconnectComputerVariables } from '../hooks/useComputerActions';
import { isThisMac, useRemoteControl } from '../hooks/useRemoteControl';
import { StartFailureNote } from './computerParts';
import { RemoteControlActionButton, RemoteControlSetup } from './remoteControlSetup';
import { useRemoteControlSetup } from './remoteControlSetupState';
import { SshSetup } from './sshSetup';
import { ThisPcFix, WindowsFix } from './WindowsFix';
import { useSshSetup } from './sshSetupState';
import { THIS_MAC_OPTION } from './providerUi';
import { isWindows } from './machineArt/machine';
import { formatSshAddress, sshReconnectTarget } from './sshTarget';
import { fixableOnPc, reconnectWay, restartRefusal, sameReconnectTarget, startFailureView, type PairsHere } from './startFailure';

/** Which machine this app can pair, as far as the shell has said. */
function pairsHere(supported: boolean | undefined): PairsHere {
  if (!canAddThisMac() || supported === false) return null;
  return appOnPc() ? 'pc' : 'mac';
}

interface ReconnectDialogProps {
  computer: Computer;
  /** The name of another computer that is this Mac or PC, in the desktop app on one. */
  thisMacIs: string | null;
  onClose: () => void;
  onSubmit: (vars: Omit<ReconnectComputerVariables, 'computerId'>) => void;
  /** The request is in flight. */
  busy: boolean;
  /** The last refusal, as the request rejected. */
  error: unknown;
  /**
   * Add the machine reached as a computer of its own, with *pick* the Add
   * dialog opens on, in place of moving this computer there.
   */
  onAddInstead?: (pick: string) => void;
  /** Opens on the command, as for a PC whose own fix said it needs a new one. */
  onCommand?: boolean;
}

function ReconnectDialog({ computer, thisMacIs, onClose, onSubmit, busy, error, onAddInstead, onCommand }: ReconnectDialogProps) {
  const t = useHereT();
  const titleId = useId();
  const computerId = computer.computer_id;
  const { data: rcStatus } = useRemoteControl({ enabled: true, poll: false });
  // A PC this one is not has the command, which is run over there.
  const [otherPc, setOtherPc] = useState(false);
  const way = reconnectWay(computer, thisMacIs, otherPc ? null : pairsHere(rcStatus?.supported));
  // A tunnel's host is only its name, which no one can dial by hand.
  const address = computer.ssh && !computer.ssh.tunnel ? formatSshAddress(computer.ssh) : '';
  // A Linux helper pairs with the same minted pairing as the SSH command.
  const pairs = way === 'ssh' || way === 'helper';
  const ssh = useSshSetup(pairs, { computerId, address });
  const failure = startFailureView(computer)?.failure ?? null;
  // Off, a move restores nothing unasked (only an offer of the last backup).
  const backupOn = computer.files_backup !== false;
  // The take-back a refusal offered, sent with the target it was refused for.
  const [sent, setSent] = useState<ComputerReconnectTarget | null>(null);

  // Kept once chosen: the computer connects while this is open.
  // A restart the app gave up on is not offered again.
  const [byCommand, setByCommand] = useState(() => onCommand || !fixableOnPc(computer)
    || (rcStatus?.supported === true && rcStatus.recovery === 'failed' && isThisMac(computer, rcStatus.fingerprint)));
  const fixLink = ssh.pairing.installer?.windows?.fixLink ?? null;
  // The PC of a server that names no link has no such program.
  const fixing = pairs && !byCommand && ssh.view === 'pairing' && (!!fixLink || !ssh.pairing.command);
  // The app on that very PC starts the connection again itself.
  const fixingHere = way === 'thisMac' && !byCommand && isThisMac(computer, rcStatus?.fingerprint);
  const mac = useRemoteControlSetup(way === 'thisMac' && !fixingHere, { computerId });

  const ready = pairs ? ssh.ready : way === 'thisMac' ? mac.ready : null;
  const target = sshReconnectTarget(ready);

  const send = (next: ComputerReconnectTarget) => {
    if (!ready || busy) return;
    setSent(next);
    onSubmit({ ssh: next, fingerprint: ready.probe.fingerprint, helper: ready.probe.helper });
  };

  const refusal = error && !busy ? restartRefusal(error, t, 'reconnect') : null;
  // Only against the login it was refused for: a new pairing is asked afresh.
  const refusedHere = !!target && !!sent && sameReconnectTarget(sent, target);
  // From what was sent, which matched the target: a move already confirmed stays.
  const takeBack = refusal?.takeOver && refusedHere && sent ? { ...sent, take_over: refusal.takeOver } : null;
  // A machine that holds nothing of the computer: moved there only once the
  // user has read that its files are not there.
  const moveTo = refusal?.moveTo && refusedHere && sent ? { ...sent, move: true } : null;

  const usable = (pairs && !fixing) || (way === 'thisMac' && !fixingHere);
  const footer = (
    <div className="flex items-center justify-end gap-2">
      <Button type="button" variant="ghost" onClick={onClose} disabled={busy}>
        {usable || ((fixing || fixingHere) && computer.status !== 'running') ? t('common.cancel') : t('common.close', 'Close')}
      </Button>
      {way === 'thisMac' && !fixingHere && mac.action ? (
        <RemoteControlActionButton state={mac} busy={busy} />
      ) : moveTo ? (
        <Button type="button" onClick={() => send(moveTo)} disabled={busy} aria-busy={busy}>
          {way === 'thisMac'
            ? t('computers:computer.reconnect.moveToMac', 'Move to this Mac')
            : t('computers:computer.reconnect.moveToMachine', 'Move to this machine')}
        </Button>
      ) : usable ? (
        <Button type="button" onClick={() => target && send(target)} disabled={busy || !target} aria-busy={busy}>
          {busy ? t('computers:computer.reconnect.submitting', 'Reconnecting...') : t('computers:computer.reconnect.submit', 'Reconnect')}
        </Button>
      ) : null}
    </div>
  );

  const reconnecting = {
    username: computer.ssh?.username ?? '',
    folder: computer.root_dir,
    moving: !!moveTo,
    helper: way === 'helper',
  };

  return (
    <ModalShell
      labelId={titleId}
      title={t('computers:computer.reconnect.title', 'Reconnect {{name}}', { name: computer.name })}
      subtitle={
        moveTo
          ? t('computers:computer.reconnect.moveDesc', 'Move this computer to the machine below. It starts there once you confirm.')
          : t(
              'computers:computer.reconnect.desc',
              'Connect this computer to its machine again. Its folder and workspaces stay as they are.',
            )
      }
      onClose={onClose}
      closeDisabled={busy}
      width="standard"
      density="form"
      stacked
      footer={footer}
    >
      <div className="flex flex-col gap-4">
        {failure && <StartFailureNote failure={failure} computer={computer} className="text-sm" />}
        {fixing && <WindowsFix computer={computer} link={fixLink} onUseCommand={() => setByCommand(true)} />}
        {pairs && !fixing && <SshSetup state={ssh} busy={busy} reconnecting={reconnecting} only={isWindows(computer.ssh) ? undefined : 'linux'} />}
        {fixingHere && <ThisPcFix computer={computer} onSetUpAgain={() => setByCommand(true)} />}
        {way === 'thisMac' && !fixingHere && (
          <RemoteControlSetup
            state={mac}
            account={rcStatus?.account ?? ''}
            linux={rcStatus?.supported ? rcStatus.linux : undefined}
            busy={busy}
            keeps={computer.root_dir}
            moving={!!moveTo}
          />
        )}
        {way === 'thisMac' && appOnPc() && mac.phase.kind === 'disclosure' && !isThisMac(computer, rcStatus?.fingerprint) && (
          <button
            type="button"
            className="tap-target self-start text-xs underline underline-offset-2"
            style={{ color: 'var(--color-text-secondary)' }}
            onClick={() => setOtherPc(true)}
          >
            {t('computers:computer.reconnect.otherPc', { name: computer.name })}
          </button>
        )}
        {way === 'elsewhere' && (
          <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }} data-testid="reconnect-elsewhere">
            {t(
              'computers:computer.reconnect.onThatMac',
              '{{name}} is connected by the {{brand}} app on its Mac. Open {{brand}} on that Mac and choose Reconnect there.',
              { name: computer.name },
            )}
          </p>
        )}
        {way === 'otherMac' && (
          <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }} data-testid="reconnect-other-mac">
            {t(
              'computers:computer.reconnect.otherMac',
              'This Mac is already {{other}}. To reconnect {{name}}, open {{brand}} on the Mac it runs on and choose Reconnect there.',
              { other: thisMacIs, name: computer.name },
            )}
          </p>
        )}
        {refusal && (
          <div
            role="alert"
            className="flex flex-col gap-1.5 rounded-md px-3 py-2 text-sm"
            style={{ backgroundColor: 'var(--color-loss-soft)', color: 'var(--color-text-primary)' }}
          >
            <p>
              {!moveTo
                ? refusal.message
                : backupOn
                  ? way === 'thisMac'
                    ? t(
                        'computers:computer.reconnect.notThisMac',
                        "This Mac isn't the one {{name}} was on: its folder and files aren't here. Workspace files come back from their backup; anything never backed up stays on the old Mac.",
                        { name: computer.name },
                      )
                    : t(
                        'computers:computer.reconnect.notThisMachine',
                        "This isn't the machine {{name}} was on: its folder and files aren't here. Workspace files come back from their backup; anything never backed up stays on the old machine.",
                        { name: computer.name },
                      )
                  : way === 'thisMac'
                    ? t(
                        'computers:computer.reconnect.notThisMacNoBackup',
                        "This Mac isn't the one {{name}} was on: its folder and files aren't here. Backup is off for this computer, so workspace files stay on the old Mac; a workspace backed up before then offers to restore that backup.",
                        { name: computer.name },
                      )
                    : t(
                        'computers:computer.reconnect.notThisMachineNoBackup',
                        "This isn't the machine {{name}} was on: its folder and files aren't here. Backup is off for this computer, so workspace files stay on the old machine; a workspace backed up before then offers to restore that backup.",
                        { name: computer.name },
                      )}
            </p>
            {moveTo && onAddInstead && (
              <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
                {way === 'thisMac'
                  ? t(
                      'computers:computer.reconnect.keepBothMacNote',
                      'To keep both, add this Mac as a computer of its own, and reconnect {{name}} from the Mac it was on.',
                      { name: computer.name },
                    )
                  : t(
                      'computers:computer.reconnect.keepBothNote',
                      'To keep both, add this machine as a computer of its own, and reconnect {{name}} to the machine it was on.',
                      { name: computer.name },
                    )}{' '}
                <button
                  type="button"
                  className="underline font-medium"
                  style={{ color: 'var(--color-text-primary)' }}
                  onClick={() => onAddInstead(way === 'thisMac' ? THIS_MAC_OPTION : 'ssh')}
                >
                  {way === 'thisMac'
                    ? t('computers:computer.reconnect.addThisMac', 'Add this Mac as a new computer')
                    : t('computers:computer.reconnect.addThisMachine', 'Add this machine as a new computer')}
                </button>
              </p>
            )}
            {takeBack && (
              <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
                {t(
                  'computers:computer.reconnect.takeBackNote',
                  '{{folder}} is this computer\'s folder. Taking it back stops the other computer working there. The files in it stay.',
                  { folder: computer.root_dir },
                )}{' '}
                <button
                  type="button"
                  className="underline font-medium"
                  style={{ color: 'var(--color-text-primary)' }}
                  onClick={() => send(takeBack)}
                >
                  {t('computers:computer.reinstall.takeBack', 'Take the folder back')}
                </button>
              </p>
            )}
          </div>
        )}
      </div>
    </ModalShell>
  );
}

export default ReconnectDialog;
