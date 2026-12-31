/**
 * What a machine's card on the rail and its details both show: the drawing
 * in its frame, the notes under its name, its spec rows, and Start or Stop.
 * The refusal under a name field is here too, shared with the create form.
 */
import { useId, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertCircle, CheckCircle2, Cloud, House, Laptop, Lock, Unplug } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { NoticePanel } from '@/components/ui/notice-panel';
import { ToggleSwitch } from '@/components/ui/switch';
import { useHereT } from '@/lib/hereT';
import { cn } from '@/lib/utils';
import type { Computer, ComputerMove, ComputerStartFailure } from '@/types/api';

import type { ThisMac } from '../hooks/useRemoteControl';
import type { PowerAction } from '../hooks/useComputerActions';
import { RuntimeProgressNote } from './RuntimeProgressNote';
import { usePrepareStage } from '../hooks/computerPreparation';
import { isComputerMoveOpen, isComputerMoveRunning } from '../hooks/useComputerMove';
import { useComputers } from '../hooks/useComputers';
import { computerMoveTargetName } from './computerMoveText';
import {
  connectionLineShows,
  isComputerInMotion,
  isComputerPreparing,
  isComputerStatusTransitional,
  ownConnection,
  prepareStepLabel,
  statusIsConnection,
  setupFailed,
} from '../utils/computerStatus';
import { ComputerStatusIndicator } from './computerStatusUi';
import { activeSpecChange, effectiveSizeLabel, specChangeLabel, SpecChangeProgress } from './specChangeUi';
import { Pill } from './pill';
import { providerIsOwnMachine, providerLabel, providerManagesSpec } from './providerUi';
import { useRule } from '@/hooks/useAccount';
import { RULE } from '@/lib/accountRules';
import { ArtFrame } from './machineArt/ArtFrame';
import { MachineArt } from './machineArt/MachineArt';
import { hostedSize, machineArtOf, machineModelOf, machineStateOf } from './machineArt/machine';
import { railOrdinal } from './computerRailState';
import { asTitle, ConnectionNotes, HelperCrashNote, NetworkNote } from './connectionNote';
import type { MoveWorkspaceTarget } from './MoveWorkspaceDialog';
import { MacTroubleLine, MacTroubleNotice } from './MacTroubleNotice';
import { pairedElsewhere, remedyShown, startFailureView } from './startFailure';
import type { SheetAction } from '@/components/modelAccess/tokenTarget';

/**
 * Everything a card or the details can ask of one machine, already bound to
 * it. The dialog owns every request; these only say which.
 */
export interface MachineActions {
  /** A start or stop of this machine is in flight. */
  powerBusy: boolean;
  power: (action: PowerAction) => void;
  /** Settles with the request; rejects with its refusal. */
  rename: (name: string) => Promise<void>;
  changeSpec: () => void;
  alwaysOnBusy: boolean;
  turnOffAlwaysOn: () => void;
  /** The file backup switch is being changed. */
  filesBackupBusy: boolean;
  setFilesBackup: (enabled: boolean) => void;
  remove: () => void;
  /** Set it up again on its machine, after a start that failed on its folder. */
  reinstall: () => void;
  /** Pair its machine again, after a start that could not reach or log in to it. */
  reconnect: () => void;
  /** Move all of it to another computer, or `back` to the one its last move left; one under way is shown instead. */
  move: (back?: boolean) => void;
  /** Move one of its workspaces to another computer. */
  moveWorkspace: (workspace: MoveWorkspaceTarget) => void;
  /** Home is moving here because this computer is being made primary. */
  movingHome: boolean;
  makePrimaryHeld: boolean;
  makePrimary: () => void;
  /** Add or replace the setup token Claude Code uses on it. */
  claudeCodeToken: (action: SheetAction) => void;
  removeClaudeCodeToken: () => void;
}

/** The pills for what a machine is to the account: its primary, or Home's stand-in. */
export function RolePills({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  return (
    <>
      {computer.is_primary && (
        <Pill icon={House} title={t('computer.primaryBadgeTitle', 'New workspaces are created on this computer')}>
          {t('computer.primaryBadge', 'Primary')}
        </Pill>
      )}
      {computer.stands_in_for_home && (
        <Pill
          icon={Cloud}
          title={t(
            'computer.standInBadgeTitle',
            "The Chief of Staff works here while your primary computer can't be reached, so this computer stays even with no workspaces. You can still remove it.",
          )}
        >
          {t('computer.standInBadge', 'Stands in for Home')}
        </Pill>
      )}
    </>
  );
}

interface MachineFrameProps {
  computer: Computer;
  index: number;
  thisMac: ThisMac | null;
  inert?: boolean;
  /** Makes the frame open the machine's details; the Details button is its keyboard way. */
  onOpen?: () => void;
  /** The surface's connection line announces the connection (`ComputerStatusIndicator`). */
  connectionSpokenElsewhere?: boolean;
}

/** The drawing in its framed ground, with mono labels in the corners. */
export function MachineFrame({ computer, index, thisMac, inert, onOpen, connectionSpokenElsewhere }: MachineFrameProps) {
  const t = useHereT();
  const preparing = isComputerPreparing(computer);
  const prepareStage = usePrepareStage(computer.computer_id);
  // The corner names the machine: its model, or the provider a hosted one runs on.
  const machineName =
    machineModelOf(computer) ??
    (computer.kind === 'ssh' ? t('computer.card.ownMachine', 'Own machine') : providerLabel(computer.kind, t));
  return (
    <ArtFrame
      className={cn(onOpen && 'is-openable')}
      inert={inert}
      onClick={onOpen}
      tl={railOrdinal(index)}
      tr={machineName}
      bl={
        <ComputerStatusIndicator
          computer={computer}
          detail={preparing ? prepareStepLabel(t, prepareStage, computer.kind) : null}
          connectionSpokenElsewhere={connectionSpokenElsewhere}
        />
      }
      br={
        (computer.is_primary || computer.stands_in_for_home || thisMac) && (
          <>
            <RolePills computer={computer} />
            {thisMac && <Pill icon={Laptop}>{t('computer.remoteControl.thisMacBadge', 'This Mac')}</Pill>}
          </>
        )
      }
    >
      <MachineArt
        art={machineArtOf(computer)}
        state={machineStateOf(computer, preparing)}
        brand={providerLabel(computer.kind, t)}
        {...hostedSize(computer)}
        label={machineName}
      />
    </ArtFrame>
  );
}

interface ComputerNotesProps {
  computer: Computer;
  thisMac: ThisMac | null;
  /**
   * `card`: only the most pressing note, for a card's fixed slot, which holds
   * one at a fixed height so a change of state never resizes it. `details`:
   * every note, including connection details. The overview keeps alerts.
   */
  variant: 'card' | 'details' | 'overview';
  /** The button that fixes what the main note says, which then reads as a panel with the button in it. */
  fix?: ReactNode;
  /** Ids the preparing note, for a control it explains. */
  prepareHintId?: string;
  /** Where an asleep Mac's connection line takes the person to keep it awake; left out, it offers nothing. */
  onKeepAwake?: () => void;
  /** Shows the move this computer is in the middle of; left out, its note says so alone. */
  onMove?: () => void;
  /** Where this Mac's notice takes the person to see its checks, on a surface that does not show them. */
  onSeeWhy?: () => void;
}

/**
 * "Couldn't start." and the server's reason: a glyph and words, as every
 * exceptional state reads, no bar, no wash. A machine the user brings is
 * never started, only connected to, so its lead says that, unless it
 * connected and Python could not be installed on it. `stale` dims a
 * failure kept on screen while a new attempt runs, which holds its place.
 */
export function StartFailureNote({ failure, computer, stale = false, fix, className }: {
  failure: ComputerStartFailure;
  computer: Pick<Computer, 'kind'>;
  stale?: boolean;
  /** Shows it as a panel, its lead the title, with this button in it. */
  fix?: ReactNode;
  className?: string;
}) {
  const { t } = useTranslation();
  const lead = statusIsConnection(computer) && !setupFailed(failure.code)
    ? t('computer.startFailure.leadConnect', "Couldn't connect.")
    : t('computer.startFailure.lead', "Couldn't start.");
  if (fix) {
    return (
      <div className={cn('computer-card-failure-panel', className)} data-testid="computer-start-failure" data-stale={stale || undefined}>
        <NoticePanel icon={AlertCircle} tone="danger" title={asTitle(lead)} actions={fix} className="computer-notice">{failure.message}</NoticePanel>
      </div>
    );
  }
  return (
    <p
      className={cn('computer-card-failure', className)}
      data-testid="computer-start-failure"
      title={failure.message}
      data-stale={stale || undefined}
    >
      <AlertCircle aria-hidden="true" className="computer-card-failure-glyph" />
      <span className="computer-card-failure-text">
        <span className="computer-card-failure-lead">{lead}</span>{' '}
        {failure.message}
      </span>
    </p>
  );
}

/** Whether a rule keeps this machine, one the user brought, from being
 *  used: it stays theirs to stop, rename and remove, and no Start is offered. */
function useOwnMachineHeld(computer: Pick<Computer, 'kind'>): { held: boolean; who: string } {
  const ownMachines = useRule(RULE.ownMachines);
  return { held: providerIsOwnMachine(computer.kind) && !ownMachines.allowed, who: ownMachines.who.start };
}

/** A move of the whole computer: under way, or waiting for its owner to read the report. */
function MoveNote({ move, variant, onMove }: { move: ComputerMove; variant: ComputerNotesProps['variant']; onMove?: () => void }) {
  const { t } = useTranslation();
  const { data } = useComputers();
  const ready = move.phase === 'ready';
  const words = t(`computers:computer.move.note.${move.phase}`, { target: computerMoveTargetName(move, data?.computers, t) });
  if (variant === 'card' || !onMove) return <p className="computer-card-note">{words}</p>;
  return (
    <NoticePanel icon={ready ? CheckCircle2 : 'busy'} role="status" className="computer-notice"
      actions={<Button size="sm" variant={ready ? 'default' : 'outline'} onClick={onMove}>{t(ready ? 'computers:computer.move.review' : 'computers:computer.move.view')}</Button>}>
      {words}
    </NoticePanel>
  );
}

/** The lines under a machine's name that say why it is not doing more, most pressing first. */
export function ComputerNotes({ computer, thisMac, variant, fix, prepareHintId, onKeepAwake, onSeeWhy, onMove }: ComputerNotesProps) {
  const { t } = useTranslation();
  const shown = startFailureView(computer);
  const own = useOwnMachineHeld(computer);
  const details = variant === 'details';
  const notes: ReactNode[] = [];
  if (isComputerMoveOpen(computer.move)) notes.push(<MoveNote key="move" move={computer.move} variant={variant} onMove={onMove} />);
  if (own.held) {
    notes.push(
      <p key="held" className="computer-card-failure computer-card-note" data-testid="computer-rule-held">
        <Lock aria-hidden="true" className="computer-card-failure-glyph" style={{ color: 'var(--color-text-tertiary)' }} />
        <span className="computer-card-failure-text">
          <span className="computer-card-failure-lead">{t('organization.machines.cantBeUsed')}</span>{' '}
          {t('organization.machines.heldBody', { who: own.who })}
        </span>
      </p>,
    );
  }
  if (shown?.failure) {
    notes.push(
      <StartFailureNote key="failure" failure={shown.failure} computer={computer} stale={shown.stale} fix={fix} className={fix ? undefined : 'computer-card-note'} />,
    );
  }
  const trouble = thisMac?.trouble ?? null;
  if (trouble) {
    notes.push(variant === 'card'
      ? <MacTroubleLine key="thisMac" trouble={trouble} className="computer-card-note" />
      : <MacTroubleNotice key="thisMac" trouble={trouble} computer={computer} onSeeWhy={onSeeWhy} className="computer-notice"
        // Its notice stands in for the connection's line, which would hold it.
        fix={!shown?.failure && connectionLineShows(computer) ? fix : undefined} />);
  }
  const settingUpPython = computer.status === 'starting' && !!computer.ssh?.runtime_profile;
  if (settingUpPython) {
    notes.push(<RuntimeProgressNote key="runtime" computerId={computer.computer_id} hintId={prepareHintId} />);
  } else if (isComputerPreparing(computer)) {
    notes.push(
      <p key="preparing" id={prepareHintId} className="computer-card-note">
        {t(
          'computer.prepare.hint',
          "Setting up this computer can take a few minutes. You can create workspaces on it once it's ready.",
        )}
      </p>,
    );
  }
  if (variant === 'card') {
    // The card's slot says the connection by its badge alone, so of the
    // connection's notes it holds only a helper that keeps restarting, and
    // that only when nothing more pressing is said there. An outdated helper
    // waits for the details.
    const { network, crashes } = ownConnection(computer)?.helper ?? {};
    return (
      <>
        {notes[0]
          ?? (network && <NetworkNote trouble={network} className="computer-card-note" />)
          ?? (crashes && <HelperCrashNote crashes={crashes} className="computer-card-note" />)}
      </>
    );
  }
  return (
    <>
      {notes}
      {!settingUpPython && (
        <ConnectionNotes computer={computer} className="computer-card-note" fix={shown?.failure ? undefined : fix} onKeepAwake={onKeepAwake}
          // This Mac's notice is read from the shell, which knows more than its line.
          // A failure being tried again has its status over it, which is all the line would add.
          alertsOnly={!!trouble || (!!shown?.failure && shown.stale) || (!details && !fix && computer.status === 'running')} />
      )}
      {/* Held stopped by a failure from before it paired elsewhere, it has neither a failure to show nor a line. */}
      {fix && !shown?.failure && !connectionLineShows(computer) && (
        <NoticePanel icon={Unplug} tone="warning" actions={fix} className="computer-notice">{t('computer.connection.pairedElsewhere')}</NoticePanel>
      )}
      {/* The server's own sentence: the machine cannot hold our key to what
          the service asks of it. */}
      {computer.ssh?.key_line_note && (
        <p className="computer-card-note" data-testid="computer-key-line-note">{computer.ssh.key_line_note}</p>
      )}
    </>
  );
}

interface ComputerSpecRowsProps {
  computer: Computer;
  /** Offers the spec dialog beside the spec; left out, the spec is only read. */
  onChangeSpec?: () => void;
  /** False where the spec is shown among the machine's facts instead. */
  spec?: boolean;
  /** Rows after these. */
  children?: ReactNode;
}

/** The spec and the workspace count, as label and value rows. */
export function ComputerSpecRows({ computer, onChangeSpec, spec = true, children }: ComputerSpecRowsProps) {
  const { t } = useTranslation();
  return (
    <dl className="computer-card-spec">
      {spec && <SpecRow computer={computer} onChangeSpec={onChangeSpec} />}
      {typeof computer.workspace_count === 'number' && (
        <div>
          <dt>{t('computer.card.workspaces', 'Workspaces')}</dt>
          <dd>{computer.workspace_count}</dd>
        </div>
      )}
      {children}
    </dl>
  );
}

/**
 * The spec a hosted machine is sized by, as a row of a `computer-card-spec`
 * list, with the way to change it when `onChangeSpec` is given; nothing for
 * a machine whose size is its own.
 */
export function SpecRow({ computer, onChangeSpec }: Pick<ComputerSpecRowsProps, 'computer' | 'onChangeSpec'>) {
  const { t } = useTranslation();
  const specChange = activeSpecChange(computer);
  const size = effectiveSizeLabel(t, computer);
  return (
    <>
      {providerManagesSpec(computer.kind) && (
        <div>
          <dt>{t('computer.card.spec', 'Spec')}</dt>
          <dd>
            {specChange && onChangeSpec ? (
              // Opens the same dialog, which shows the change's progress, not a picker.
              <button type="button" className="hover:opacity-80" aria-label={specChangeLabel(t, specChange)} onClick={onChangeSpec}>
                <SpecChangeProgress change={specChange} asLabel />
              </button>
            ) : specChange ? (
              <SpecChangeProgress change={specChange} asLabel />
            ) : onChangeSpec ? (
              <>
                <span>{size}</span>
                <button
                  type="button"
                  className="computer-card-link"
                  aria-label={t('workspace.changeSpec', 'Change spec')}
                  onClick={onChangeSpec}
                  disabled={isComputerStatusTransitional(computer.status) || computer.status === 'deleted' || isComputerMoveRunning(computer.move)}
                >
                  {t('computer.card.changeSpec', 'Change')}
                </button>
              </>
            ) : (
              size
            )}
          </dd>
        </div>
      )}
    </>
  );
}

/**
 * The fix `startFailureView` offers: Reinstall or Reconnect for a machine
 * whose connection failed for a reason waiting cannot fix, that paired with
 * another account, or that is away, and Try again for one that was reached and
 * failed there. The machine offers no Start, so it stands alone, and quieter
 * where turning the machine on may be all it needs.
 */
export function StartFailureAction({ computer, thisMac, actions }: {
  computer: Computer;
  thisMac: ThisMac | null;
  actions: Pick<MachineActions, 'powerBusy' | 'power' | 'reinstall' | 'reconnect'>;
}) {
  const { t } = useTranslation();
  const view = startFailureView(computer);
  const remedy = remedyShown(computer, thisMac?.trouble ?? null);
  if (!view || !remedy) return null;
  const fix = {
    reinstall: { label: t('computer.startFailure.reinstall', 'Reinstall…'), run: actions.reinstall },
    reconnect: { label: t('computer.startFailure.reconnect', 'Reconnect…'), run: actions.reconnect },
    retry: { label: t('computers:thisMac.tryAgain'), run: () => actions.power('start') },
  }[remedy];
  return (
    // Held, disabled, beside a failure kept while an attempt runs, as Start
    // and Stop are held.
    <Button
      size="sm"
      variant={view.failure || pairedElsewhere(computer) ? 'default' : 'outline'}
      disabled={actions.powerBusy || isComputerStatusTransitional(computer.status)}
      onClick={fix.run}
      data-computer-remedy
    >
      {fix.label}
    </Button>
  );
}

/**
 * Start or Stop, whichever the machine is not. While it starts or stops the
 * button stays, held, as the one it will be next (Stop while starting), so
 * nothing around it moves as the state changes; its spinner says what is
 * happening. None for a machine being built for the first time, nor for one
 * the user brings, whose status is its connection: the app never starts or
 * stops that one, and the server refuses to.
 */
export function PowerButton({ computer, actions }: { computer: Computer; actions: Pick<MachineActions, 'powerBusy' | 'power'> }) {
  const { t } = useTranslation();
  const specChange = activeSpecChange(computer);
  // A move starts and stops it as it needs to.
  const held = actions.powerBusy || !!specChange || isComputerMoveRunning(computer.move);
  const own = useOwnMachineHeld(computer);
  if (statusIsConnection(computer)) return null;
  if (computer.status === 'starting' || computer.status === 'stopping') {
    if (isComputerPreparing(computer)) return null;
    return (
      <Button size="sm" disabled data-computer-power>
        {computer.status === 'starting' ? t('computer.stop', 'Stop') : t('computer.start', 'Start')}
      </Button>
    );
  }
  if (isComputerInMotion(computer.status)) return null;
  // Stopping a machine a rule holds stays open; starting one does not.
  if (own.held && computer.status !== 'running') return null;
  if (computer.status === 'running') {
    return (
      <Button
        size="sm"
        disabled={held}
        onClick={() => actions.power('stop')}
        data-computer-power
      >
        {t('computer.stop', 'Stop')}
      </Button>
    );
  }
  return (
    <Button
      size="sm"
      disabled={held || computer.status === 'deleted'}
      onClick={() => actions.power('start')}
      data-computer-power
    >
      {t('computer.start', 'Start')}
    </Button>
  );
}

interface ToggleRowProps {
  label: string;
  checked: boolean;
  onChange: () => void;
  disabled?: boolean;
  /** The line that explains the switch, read with it. */
  describedBy?: string;
}

/** A switch as a label and value row of a `computer-card-spec` list. */
export function ToggleRow({ label, checked, onChange, disabled, describedBy }: ToggleRowProps) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>
        <ToggleSwitch
          checked={checked}
          onChange={onChange}
          disabled={disabled}
          ariaLabel={label}
          ariaDescribedBy={describedBy}
        />
      </dd>
    </div>
  );
}

/** One setting of the computer's, as a section of the details: its switch,
 *  the hint under it, and anything that goes with it after. */
export function SettingToggle({ label, checked, onChange, disabled, hint, children }: Omit<ToggleRowProps, 'describedBy'> & {
  hint: ReactNode;
  children?: ReactNode;
}) {
  const hintId = useId();
  return (
    <section className="computer-details-group">
      <dl className="computer-card-spec mt-0">
        <ToggleRow label={label} checked={checked} onChange={onChange} disabled={disabled} describedBy={hintId} />
      </dl>
      <p id={hintId} className="mt-1.5 text-[12px]" style={{ color: 'var(--color-text-secondary)' }}>
        {hint}
      </p>
      {children}
    </section>
  );
}

/** What ties a name field to the refusal under it, spread on the field. */
interface RefusedField {
  'aria-invalid'?: true;
  'aria-describedby'?: string;
}

/**
 * A name field and the server's refusal of what it holds, said under it: the
 * field reads as invalid, is described by the line that says why, and takes
 * the danger edge in place of its own. The create form and the rename in
 * place share it, so a taken name reads the same in both.
 */
export function NameRefusal({ refusal, saidIn, edge, children }: {
  refusal: string | null;
  /** The id of the element that says it instead, for a form with no line to spare. */
  saidIn?: string;
  /** The field's border while nothing is refused. */
  edge: string;
  /** The field, given what ties it to the refusal and the border to draw. */
  children: (field: RefusedField, borderColor: string) => ReactNode;
}) {
  const own = useId();
  const id = saidIn ?? own;
  return (
    <>
      {children(refusal ? { 'aria-invalid': true, 'aria-describedby': id } : {}, refusal ? 'var(--color-icon-danger)' : edge)}
      {refusal && !saidIn && (
        <p id={id} role="alert" className="text-xs" style={{ color: 'var(--color-icon-danger)' }}>
          {refusal}
        </p>
      )}
    </>
  );
}
