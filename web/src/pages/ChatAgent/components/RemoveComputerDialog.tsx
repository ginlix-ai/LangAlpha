/**
 * Confirm removing a computer. Removal deletes a sandbox and its disk, but
 * leaves the files on a machine the user brings, so the dialog says which,
 * once, plainly, and the button names the act. Workspaces on it go too, each
 * named here, so the user empties and removes it in one step rather than
 * leaving to delete them one by one; only the ones named are sent.
 *
 * A primary the user brought takes Home with it, so removing one first asks
 * which computer Home moves to; that computer becomes primary, and the
 * removal follows once Home is there. The user's only computer can't be
 * removed, so the dialog offers to add another instead. Files Home's
 * Chief of Staff wrote on it while Home's machine was away and that never
 * reached Home go with it, so the dialog names them.
 *
 * The workspaces move to another computer unless the user chooses to delete
 * them. The server moves them one at a time, then Home, then removes the
 * computer, so the dialog shows how far that is and may be closed meanwhile.
 *
 * Chats and commands running on it refuse the removal. The refusal names
 * them, and the button then stops them and removes the computer in one go.
 *
 * Opened over the Computers dialog, which owns the request and the refusal;
 * mounted only while open.
 */
import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { CheckboxChoice } from '@/components/ui/choice';
import { Loader } from '@/components/ui/loader';
import { ModalShell } from '@/components/ui/ModalShell';
import { Select } from '@/components/ui/select';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { useLocale } from '@/hooks/useLocale';
import { useHereT } from '@/lib/hereT';
import type { Computer, ComputerRemoval } from '@/types/api';
import type { HomeLeftOnStandIn, RemovalMove } from '../utils/api';

import type { RunningThread } from '../hooks/useComputerActions';
import { useComputerOptionLabel } from '../hooks/useComputerOptionLabel';
import { machineName, namedFiles } from '../hooks/useHomePlacement';
import { computerStatusUi, homeEligibility, isComputerPreparing } from '../utils/computerStatus';
import { ComputerRefusal } from './ComputerRefusal';
import { RadioCardGroup } from './radioCardGroup';

type Translate = ReturnType<typeof useTranslation>['t'];

/** Workspaces the list shows whole before it scrolls. */
const ROWS_SHOWN = 3;

/** What happens to the workspaces. */
const DELETE = 'delete';
const MOVE = 'move';

export interface RemoveChoices {
  /** The box's state, and false where the box is not shown. */
  removeKey: boolean;
  /** The workspaces the dialog named, to move or else delete first. */
  workspaceIds: string[];
  /** Take the app's files off a machine the user brought. */
  deleteFiles: boolean;
  /** The computer Home moves to first, for a primary. */
  homeTo: string | null;
  /** The workspaces that move elsewhere first; null when they are deleted, or there are none. */
  move: RemovalMove | null;
  /** Stop what the last refusal named as running first. */
  stopRunning: boolean;
}

interface RemoveComputerDialogProps {
  computerId: string;
  name: string;
  /** The row's count: whether there are workspaces to name, before the list has answered. */
  workspaceCount: number;
  /** Where its files stay after the removal, on a machine the user brings; null when they go with it. */
  filesKeptIn: string | null;
  /** Our key sits in the machine's authorized_keys, so the user may choose to take it out. */
  holdsOurKey: boolean;
  /** The computer is this Mac or PC, whose remote control goes off with it. */
  turnsOffRemoteControl?: boolean;
  /**
   * The user's other computers, when this one is the primary and Home has to
   * move off it first; null otherwise. Empty: it is their only computer.
   */
  homeTargets?: readonly Computer[] | null;
  /** This computer can't be reached, so Home is restored from its backup. */
  homeFromBackup?: boolean;
  /**
   * Files Home's stand-in holds here that a hand-back left and Home lacks,
   * named by the computer Home lives on; null when there are none.
   */
  homeFilesLeft?: (HomeLeftOnStandIn & { homeComputer: string | null }) | null;
  /** The user's other computers that can take its workspaces now. */
  moveTargets?: readonly Computer[];
  /** The removal under way, while workspaces and then Home move off it. */
  moving?: ComputerRemoval | null;
  /** Opens New computer, for a user whose only computer this is. */
  onAddComputer: () => void;
  onClose: () => void;
  onConfirm: (choices: RemoveChoices) => void;
  /** The request is in flight. */
  busy: boolean;
  /** The last refusal, already worded for the user. */
  error: string | null;
  /** The refusal was for its being the user's only computer. */
  onlyComputer?: boolean;
  /** The chats the refusal named as running on it; empty when that is not why. */
  running?: readonly RunningThread[];
}

function RemoveComputerDialog({
  computerId,
  name,
  workspaceCount,
  filesKeptIn,
  holdsOurKey,
  turnsOffRemoteControl = false,
  homeTargets = null,
  homeFromBackup = false,
  homeFilesLeft = null,
  moveTargets = [],
  moving = null,
  onAddComputer,
  onClose,
  onConfirm,
  busy,
  error,
  onlyComputer = false,
  running = [],
}: RemoveComputerDialogProps) {
  const t = useHereT();
  const locale = useLocale();
  const titleId = useId();
  const listLabelId = useId();
  // On by default: a login left behind on a machine we no longer use is the
  // surprise, taking it out is not. Mounted only while open, so each open starts here.
  const [removeKey, setRemoveKey] = useState(true);
  // Off by default: the files are on the user's own machine, and a folder
  // there may hold work kept nowhere else.
  const [deleteFiles, setDeleteFiles] = useState(false);
  // The full list, the same the gallery reads, filtered to this machine. Home
  // is never on one that can be removed, so it is left out. Until the list
  // answers the button waits: it would otherwise delete workspaces unnamed.
  const hasWorkspaces = workspaceCount > 0;
  const { data, isPending, isError } = useAllWorkspaces({ enabled: hasWorkspaces });
  const workspaces = hasWorkspaces ? (data?.workspaces ?? []).filter((w) => w.computer_id === computerId) : [];
  const listWaiting = hasWorkspaces && isPending;
  // While it waits it counts the row's own, so the dialog opens at its size.
  const count = listWaiting ? workspaceCount : workspaces.length;
  // Deleting workspaces is the part a reflex click would regret, so the
  // button waits for the user to say they read the list. The tick holds for
  // the list they read: one that changes under it (a workspace made in
  // another tab) asks again, rather than sending one they never saw.
  const listed = workspaces.map((w) => w.workspace_id).join(',');
  const [acknowledgedList, setAcknowledgedList] = useState<string | null>(null);
  const acknowledged = acknowledgedList === listed;
  // Where Home goes: the first computer that can take it, until one is picked.
  const [pickedHome, setPickedHome] = useState<string | null>(null);
  const canTakeHome = (homeTargets ?? []).filter((c) => homeEligibility(c).ok);
  const homeTarget = canTakeHome.find((c) => c.computer_id === pickedHome) ?? canTakeHome[0];
  const homeTo = homeTarget?.computer_id ?? null;
  const homeName = homeTarget?.name ?? '';
  const isOnly = onlyComputer || homeTargets?.length === 0;
  const homeHeld = !!homeTargets && !homeTo;
  // Where the workspaces can go: with Home, or for any other computer
  // wherever has room for them. Moving is offered first, since it loses nothing.
  const canMoveTo = homeTargets ? moveTargets.filter((c) => c.computer_id === homeTo) : moveTargets;
  const [fate, setFate] = useState<typeof MOVE | typeof DELETE>(MOVE);
  const chooseFate = (next: typeof fate) => {
    setFate(next);
    // With nowhere left to move them they can only be deleted, which a tick
    // from before they were to move must not agree to.
    setAcknowledgedList(null);
  };
  const [pickedPlace, setPickedPlace] = useState<string | null>(null);
  const moveTarget = fate === DELETE || count === 0
    ? null
    : canMoveTo.find((c) => c.computer_id === pickedPlace) ?? canMoveTo[0] ?? null;
  const deletes = count > 0 && !moveTarget;
  // Accepted, it goes on by itself on the server.
  const mayClose = !busy || !!moving;
  // What was chosen is settled by then: only what is left and how far it is show.
  const choosing = !moving;

  const footer = (
    <div className="flex items-center justify-end gap-2">
      <Button type="button" variant="ghost" onClick={onClose} disabled={!mayClose}>
        {moving ? t('common.close', 'Close') : t('common.cancel')}
      </Button>
      <Button
        type="button"
        variant="destructive"
        onClick={() => onConfirm({
          removeKey: holdsOurKey && removeKey,
          workspaceIds: moveTarget ? [] : workspaces.map((w) => w.workspace_id),
          deleteFiles: !!filesKeptIn && deleteFiles,
          homeTo: homeTargets ? homeTo : null,
          move: moveTarget && {
            to: moveTarget.computer_id,
            workspaceIds: workspaces.map((w) => w.workspace_id),
            fromBackup: homeFromBackup,
          },
          stopRunning: running.length > 0,
        })}
        disabled={busy || isOnly || homeHeld || listWaiting || (hasWorkspaces && isError) || (deletes && !acknowledged)}
        aria-busy={busy}
      >
        {confirmLabel(t, { moving, busy, stops: running.length > 0, moves: !!moveTarget, count })}
      </Button>
    </div>
  );

  return (
    <ModalShell
      labelId={titleId}
      title={t('computers:computer.removeTitle', 'Remove {{name}}?', { name })}
      onClose={onClose}
      closeDisabled={!mayClose}
      width={hasWorkspaces || homeTargets ? 'standard' : 'narrow'}
      density="form"
      stacked
      footer={footer}
      message={error && !busy && !onlyComputer && (running.length > 0
        ? t(
          'computers:computer.removeRunning.message',
          'Still running on this computer: {{chats}}. Going on stops everything running on it; unfinished work is lost.',
          { chats: namedFiles(t, running.map((r) => r.title || t('nav.untitledThread', 'Untitled')), locale) },
        )
        : error)}
    >
      <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>
        {filesKeptIn
          ? deleteFiles
            ? t('computers:computer.removeBodyOwnMachineDelete', 'We stop using this machine and delete what {{brand}} put there.')
            : t(
                'computers:computer.removeBodyOwnMachine',
                'We stop using this machine and remove what we set up there for it. Your files in {{folder}} stay.',
                { folder: filesKeptIn },
              )
          : t('computers:computer.removeBody', "Its sandbox and everything on its disk are deleted. This can't be undone.")}
      </p>
      {homeFilesLeft && (
        <p data-testid="remove-computer-home-files" className="text-sm" style={{ color: 'var(--color-text-primary)' }}>
          {homeFilesLeft.failed || homeFilesLeft.paths.length === 0
            ? t('computers:computer.removeHomeFiles.failed', { mac: machineName(t, homeFilesLeft.homeComputer) })
            : t('computers:computer.removeHomeFiles.left', { files: namedFiles(t, homeFilesLeft.paths, locale) })}
        </p>
      )}
      {choosing && homeTargets && homeTargets.length > 0 && (
        <div className="flex flex-col gap-1.5" data-testid="remove-computer-home">
          <ComputerSelect
            label={t('computers:computer.removeHome.label', 'Home moves to')}
            computers={homeTargets}
            heldBy={(c) => homeHeldNote(t, c)}
            value={homeTo}
            onChange={setPickedHome}
            disabled={busy}
          />
          <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {homeFromBackup && homeName && moveTarget
              ? t(
                'computers:computer.removeMove.withHomeFromBackup',
                "{{from}} can't be reached, so Home and the workspaces are restored on {{name}} from their last backups. Changes since then aren't included.",
                { from: name, name: homeName },
              )
              : homeFromBackup && homeName
              ? t(
                'computers:computer.makePrimary.fromBackup',
                "{{from}} can't be reached, so Home is restored on {{name}} from its last backup.",
                { from: name, name: homeName },
              )
              : t('computers:computer.removeHome.becomesPrimary', 'The computer you pick becomes your primary computer.')}
          </p>
        </div>
      )}
      {isOnly && (
        <ComputerRefusal
          refusal={{ kind: 'onlyComputer' }}
          message={t('computer.removeRefused.onlyComputer', "This is your only computer, so it can't be removed. Add another computer first.")}
          onOpen={onAddComputer}
          alert={onlyComputer}
          disabled={busy}
        />
      )}
      {hasWorkspaces && isError && (
        <p className="text-sm" role="alert" style={{ color: 'var(--color-icon-danger)' }}>
          {t('computers:computer.removeWorkspacesFailed', "Couldn't read the workspaces on it. Close this and try again.")}
        </p>
      )}
      {count > 0 && (
        <div className="flex flex-col gap-1.5" data-testid="remove-computer-workspaces">
          <p id={listLabelId} className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>
            {moving || canMoveTo.length > 0
              ? t('computers:computer.removeMove.list', { count })
              : t('computers:computer.removeWorkspaces', { count })}
          </p>
          <ul
            // Every one is named, since they are what goes. The half row at the
            // bottom of a long list says it scrolls, and a tab stop lets the
            // keyboard scroll it.
            tabIndex={count > ROWS_SHOWN ? 0 : undefined}
            aria-labelledby={listLabelId}
            className="flex max-h-21 flex-col gap-0.5 overflow-y-auto rounded-md border px-3 py-2 text-sm"
            style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}
          >
            {listWaiting && Array.from({ length: Math.min(count, ROWS_SHOWN + 1) }, (_, i) => (
              <li key={i} className="flex shrink-0 items-center gap-2" style={{ color: 'var(--color-text-tertiary)' }}>
                {i === 0 ? (
                  <>
                    <Loader size={12} style={{ color: 'var(--color-accent-primary)' }} />
                    {t('computers:computer.removeWorkspacesLoading', 'Finding the workspaces on it...')}
                  </>
                ) : '\u00a0'}
              </li>
            ))}
            {workspaces.map((w) => (
              <li key={w.workspace_id} className="shrink-0 truncate">{w.name}</li>
            ))}
          </ul>
        </div>
      )}
      {choosing && count > 0 && canMoveTo.length > 0 && (
        <div className="flex flex-col gap-3" data-testid="remove-computer-move">
          <RadioCardGroup
            options={[
              {
                value: MOVE,
                title: canMoveTo.length === 1
                  ? t('computers:computer.removeMove.to', 'Move to {{name}}', { name: canMoveTo[0].name })
                  : t('computers:computer.removeMove.toAnother', 'Move to another computer'),
                description: t('computers:computer.removeMove.toHint', 'Files, threads and settings go along.'),
                disabled: busy,
              },
              {
                value: DELETE,
                title: t('computers:computer.removeMove.delete', 'Delete'),
                description: t('computers:computer.removeMove.deleteHint', 'Workspaces and their threads are deleted for good.'),
                disabled: busy,
              },
            ]}
            columns={2}
            labelHidden
            value={moveTarget ? MOVE : DELETE}
            onChange={chooseFate}
            label={t('computers:computer.removeMove.label', { count })}
          />
          {moveTarget && canMoveTo.length > 1 && (
            <ComputerSelect
              label={t('computers:computer.removeMove.destination', 'Workspaces move to')}
              computers={canMoveTo}
              value={moveTarget.computer_id}
              onChange={setPickedPlace}
              disabled={busy}
            />
          )}
          {moveTarget && !(homeFromBackup && homeTargets) && (
            <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {homeFromBackup
                ? t(
                  'computers:computer.removeMove.fromBackup',
                  "{{from}} can't be reached, so workspaces are restored from their last backups. Changes since then aren't included.",
                  { from: name },
                )
                : filesKeptIn
                  ? t('computers:computer.removeMove.notMoved', "Installed dependencies, caches and Git history over 1 GB aren't moved.")
                  : t(
                    'computers:computer.removeMove.notMovedDeleted',
                    "Installed dependencies and caches aren't moved. They're deleted with this computer.",
                  )}
            </p>
          )}
        </div>
      )}
      {choosing && filesKeptIn && (
        <CheckboxChoice
          checked={deleteFiles}
          onCheckedChange={setDeleteFiles}
          disabled={busy}
          markClassName="mt-0.5"
          className="items-start gap-2 rounded-md text-sm"
          style={{ color: 'var(--color-text-primary)' }}
        >
          <span className="flex min-w-0 flex-col gap-0.5 break-words">
            <span>{t('computers:computer.alsoDeleteFiles', "Also delete {{brand}}'s files from this machine")}</span>
            <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {moveTarget
                ? t(
                  'computers:computer.removeMove.deleteFilesHint',
                  "Deletes the runtime in ~/.langalpha (about 3 GB) unless another computer uses it. Copies of the moved workspaces and your own files stay. The machine has to be connected.",
                )
                : t(
                'computers:computer.alsoDeleteFilesHint',
                "Deletes the workspaces' folders and the runtime in ~/.langalpha (about 3 GB) unless another computer uses it. Your own files stay. The machine has to be connected. Unchecked, the runtime still goes the next time another computer on this login updates its runtime.",
              )}
            </span>
          </span>
        </CheckboxChoice>
      )}
      {choosing && turnsOffRemoteControl && (
        <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>
          {t('computers:computer.remoteControl.removeTurnsOff', 'Remote control on this Mac turns off too.')}
        </p>
      )}
      {choosing && holdsOurKey && (
        <CheckboxChoice
          checked={removeKey}
          onCheckedChange={setRemoveKey}
          disabled={busy}
          className="items-center gap-2 rounded-md text-sm"
          style={{ color: 'var(--color-text-primary)' }}
        >
          <span>{t('computers:computer.removeKey', 'Remove our key from ~/.ssh/authorized_keys')}</span>
        </CheckboxChoice>
      )}
      {choosing && deletes && (
        <CheckboxChoice
          checked={acknowledged}
          onCheckedChange={(on) => {
            // Ticked with nowhere to move them, it is a choice to delete them,
            // which holds should a place to move them come back.
            if (on) setFate(DELETE);
            setAcknowledgedList(on ? listed : null);
          }}
          disabled={busy}
          size="md"
          markClassName="mt-0.5"
          className="items-start gap-2 rounded-md text-sm"
          style={{ color: 'var(--color-text-primary)' }}
        >
          <span>
            {count === 1 && workspaces[0]
              ? t('computers:computer.removeWorkspacesAcknowledgeOne', 'I understand {{name}} and its threads are deleted for good', { name: workspaces[0].name })
              : t('computers:computer.removeWorkspacesAcknowledge', { count })}
          </span>
        </CheckboxChoice>
      )}
      {moving && (
        <div className="flex items-start gap-2 text-sm" role="status" aria-live="polite" style={{ color: 'var(--color-text-primary)' }}>
          <Loader size={14} className="mt-0.5 text-(--color-accent-primary)" />
          <span className="flex min-w-0 flex-col gap-0.5 break-words">
            <span>
              {moving.state === 'waiting_for_home'
                ? t('computers:computer.makePrimary.movingHome', 'Moving Home…')
                : moving.workspace_name && moving.to_move
                  ? t('computers:computer.removeMove.progress', 'Moving {{workspace}} ({{n}} of {{total}})', {
                    workspace: moving.workspace_name,
                    n: Math.min((moving.moved ?? 0) + 1, moving.to_move),
                    total: moving.to_move,
                  })
                  : t('computers:computer.removeMove.moving', 'Moving workspaces…')}
            </span>
            <span className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
              {t('computers:computer.removeMove.progressHint', 'You can close this. The computer is removed once everything has moved.')}
            </span>
          </span>
        </div>
      )}
    </ModalShell>
  );
}

/** What the button does, or what it started is doing. */
function confirmLabel(
  t: Translate,
  { moving, busy, stops, moves, count }: {
    moving: ComputerRemoval | null; busy: boolean; stops: boolean; moves: boolean; count: number;
  },
): string {
  if (moving?.state === 'waiting_for_home') return t('computers:computer.makePrimary.movingHome', 'Moving Home…');
  if (moving) return t('computers:computer.removeMove.moving', 'Moving workspaces…');
  if (busy) return t('computers:computer.removing', 'Removing...');
  if (stops && moves) return t('computers:computer.removeRunning.confirmMove', 'Stop, move and remove');
  if (stops) return t('computers:computer.removeRunning.confirm', 'Stop and remove');
  if (moves) return t('computers:computer.removeMove.confirm', 'Move and remove');
  if (count > 0) return t('computers:computer.removeWithWorkspaces', { count });
  return t('computers:computer.removeConfirm', 'Remove computer');
}

/** Why a computer can't hold Home now; undefined when it can. */
function homeHeldNote(t: Translate, computer: Computer): string | undefined {
  const home = homeEligibility(computer);
  if (home.ok) return undefined;
  if (home.held === 'unreachable') return t('computers:computer.removeHome.unreachable', "Can't be reached");
  if (home.backupOff) return t('computers:computer.removeHome.backupOff', 'Backup off');
  if (isComputerPreparing(computer)) return '';
  const status = computerStatusUi(computer);
  return t(status.labelKey, status.fallback);
}

/** One of the user's computers, picked as New workspace picks one; one held is shown with why. */
function ComputerSelect({ label, computers, heldBy, value, onChange, disabled }: {
  label: string;
  computers: readonly Computer[];
  /** Why a computer can't be picked, empty where its name says so; undefined when it can. */
  heldBy?: (computer: Computer) => string | undefined;
  value: string | null;
  onChange: (computerId: string) => void;
  disabled: boolean;
}) {
  const { t } = useTranslation();
  const id = useId();
  const optionLabel = useComputerOptionLabel(computers, { enabled: true });
  return (
    <div className="flex flex-col gap-1.5">
      <label htmlFor={id} className="text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>{label}</label>
      <Select id={id} value={value ?? ''} onChange={(e) => onChange(e.target.value)} disabled={disabled}>
        {computers.map((c) => {
          const held = heldBy?.(c);
          return (
            <option key={c.computer_id} value={c.computer_id} disabled={held !== undefined}>
              {[optionLabel(c), held].filter(Boolean).join(' · ')}
            </option>
          );
        })}
      </Select>
    </div>
  );
}

export default RemoveComputerDialog;
