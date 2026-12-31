/** Shared by the Settings page and the in-chat computer dialog. */
import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { AppWindow, ChevronLeft, ChevronRight, Cpu, Ellipsis, Folder, HardDrive, Network, Pencil, PackageSearch, SquareTerminal, Terminal, type LucideIcon } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import '@/pages/Settings/Settings.css';
import { toast } from '@/components/ui/use-toast';
import { SwapCell } from '@/components/ui/crossfade';
import { Loader } from '@/components/ui/loader';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes, monthDay } from '@/lib/format';
import { useIsPresent } from '@/lib/framer';
import { useHereT } from '@/lib/hereT';
import { DURATION } from '@/lib/motion';
import type { Computer } from '@/types/api';

import { useBrowserHere } from '../hooks/useBrowserHere';
import { isComputerMoveRunning } from '../hooks/useComputerMove';
import { useComputerProviders, useComputerStorage } from '../hooks/useComputers';
import type { DetailsFocus } from '../hooks/computerPanelStore';
import type { ThisMac } from '../hooks/useRemoteControl';
import { CLAUDE_CODE_CONNECTION } from '@/lib/claudeCode';
import { MachineArt } from './machineArt/MachineArt';
import { ComputerStatusIndicator } from './computerStatusUi';
import { useBrowserQuality } from './browserQuality';
import { useUpgradingRuntime } from '../hooks/useComputerRuntime';
import { SystemDependencies } from './SystemDependencies';
import { RuntimeOptions } from './RuntimeOptions';
import { RuntimeHealth } from './RuntimeHealth';
import { remedyShown } from './startFailure';
import { RuntimeUpdateNote } from './RuntimeUpdateNote';
import { PackageManager, WorkspaceStats } from './WorkspaceControls';
import { RuntimeSetting } from './RuntimeChoice';
import { BrowserQualitySetting } from './BrowserQualitySetting';
import { BrowserSigninsSetting } from './BrowserSigninsSetting';
import { BrowserWindowSetting } from './BrowserWindowSetting';
import {
  homeEligibility,
  isComputerPreparing,
  isComputerStatusTransitional,
  ownMachineOffline,
  statusIsConnection,
} from '../utils/computerStatus';
import { DiskBar, DiskUsageText, diskLevelColor } from './computerDiskUi';
import { activeSpecChange, effectiveSize, effectiveSizeLabel } from './specChangeUi';
import { COMPUTER_NAME_MAX, computerNameTakenMessage } from '../utils/computerName';
import { MakePrimaryButton } from './MakePrimaryDialog';
import { providerLabel, providerIsOwnMachine, providerManagesSpec } from './providerUi';
import { hostedSize, isWindows, localMachine, machineArtOf, machineModelOf, machineStateOf } from './machineArt/machine';
import { ComputerFacts } from './computerFacts';
import { ComputerClaudeCode } from './ComputerClaudeCode';
import { ComputerConnection } from './ComputerConnection';
import {
  ComputerNotes,
  ComputerSpecRows,
  RolePills,
  NameRefusal,
  PowerButton,
  SpecRow,
  StartFailureAction,
  ToggleRow,
  type MachineActions,
} from './computerParts';
import { railOrdinal } from './computerRailState';

type Translate = ReturnType<typeof useTranslation>['t'];

interface ComputerDetailsProps {
  computer: Computer;
  /** Its place in the rail, from 1, and how many machines the rail holds. */
  index?: number;
  total: number;
  onBack: () => void;
  /** A direct opening names its origin in place of the computer rail. */
  backLabel?: string;
  /** The workspace it was opened from, whose packages and usage it can show. */
  workspaceId?: string;
  thisMac: ThisMac | null;
  showProvider: boolean;
  actions: MachineActions;
  /** What it opens on, in place of the overview. */
  focus?: DetailsFocus;
}

/** Brings a setting drawn under `root` into view and focus; false where it is not drawn. */
function reveal(root: HTMLElement | null, setting: 'keepAwake'): boolean {
  const target = root?.querySelector<HTMLElement>(`[data-setting="${setting}"]`);
  if (!target) return false;
  target.scrollIntoView?.({ block: 'nearest', behavior: 'smooth' });
  target.focus({ preventScroll: true });
  return true;
}

function ComputerDetails({ computer, index, total, onBack, backLabel, workspaceId, thisMac, showProvider, actions, focus }: ComputerDetailsProps) {
  const t = useHereT();
  const locale = useLocale();
  const prepareHintId = useId();
  const removeHintId = useId();
  const backRef = useRef<HTMLButtonElement>(null);
  const isTransitional = isComputerStatusTransitional(computer.status);
  const disk = computer.disk ?? null;
  const specChange = activeSpecChange(computer);
  const moving = isComputerMoveRunning(computer.move);
  const managesSpec = providerManagesSpec(computer.kind);
  const browserHere = useBrowserHere(computer);
  // A hosted primary is kept, so it offers no Remove at all. Every other
  // computer offers it, held while the server would refuse, with the reason
  // under it; on a primary the user brings the confirmation asks where Home
  // goes. Workspaces on it do not hold it: the confirmation offers to delete them.
  const removable = !computer.is_primary || providerIsOwnMachine(computer.kind);
  const removeHeld = removable ? removeBlock(computer, actions.powerBusy) : null;
  const removeHint = removeHeld ? removeBlockHint(t, removeHeld, computer) : null;
  // Backup off is not held here: the confirmation offers to turn it on.
  const home = homeEligibility(computer);
  const primaryUnreachable = !computer.is_primary && home.held === 'unreachable';
  // Make primary asked with the create, which the server could not apply:
  // said here, beside the button that asks again.
  const primaryDropped = !computer.is_primary && computer.make_primary?.state === 'dropped' ? computer.make_primary : null;
  const primaryHintId = useId();
  const [page, setPage] = useState<DetailPage>(focus ? 'connection' : 'overview');
  const [checkFrom, setCheckFrom] = useState<DetailPage>('overview');
  const parent = page === 'check' ? checkFrom : 'overview';
  const rootRef = useRef<HTMLDivElement>(null);
  const initialFocus = useRef(focus === 'keepAwake' ? focus : undefined);
  const previous = useRef<DetailPage>('overview');
  const overview = page === 'overview';
  const machine = computer.kind === 'local' ? localMachine(computer) : computer.ssh;
  const system = machine?.distro || systemName(machine?.os) || machineModelOf(computer) || (managesSpec ? 'Linux' : providerLabel(computer.kind, t));
  const profile = computer.ssh?.runtime_profile;
  const canInspectSystem = computer.status === 'running' && computer.ssh?.helper && computer.ssh.os?.toLowerCase() === 'linux';
  const phase = computer.ssh?.runtime_upgrade;
  const upgrading = useUpgradingRuntime(computer.computer_id);
  const workspace = workspaceId && computer.status === 'running' && !upgrading
    ? { id: computer.computer_id, workspaceId } : null;
  // Its checks run on the machine, so one that is away offers none, nor one
  // whose first setup never finished, with nothing there to check.
  const away = ownMachineOffline(computer) || !!thisMac?.trouble;
  const remedy = remedyShown(computer, thisMac?.trouble ?? null);
  const canCheck = !upgrading && !away && !!computer.ssh && !!computer.provider_ref && ['running', 'error', 'stopped'].includes(computer.status);
  const browserPage = page === 'browser' && browserHere && computer.status === 'running';
  const quality = useBrowserQuality(browserHere ? computer : null);
  // A hosted computer's size is what the row leads to changing; a machine of the user's own says what it has.
  const summary = managesSpec ? effectiveSizeLabel(t, computer) : [
    machine?.cores && t('computers:computer.page.cores', { count: machine.cores }),
    machine?.memory_bytes && t('computers:computer.machine.gb', { count: Math.round(machine.memory_bytes / 2 ** 30) }),
  ].filter(Boolean).join(' · ');
  const labels = {
    overview: computer.name,
    manage: t('computers:computer.page.manage'),
    runtime: t('computer.ssh.runtime'),
    dependencies: t('computers:computer.dependencies.title'),
    browser: t('computers:computer.page.browser'),
    connection: t('computers:computer.connectionDetails.title'),
    system: t('computers:computer.page.system'),
    storage: managesSpec ? t('computers:computer.card.storage') : t('computers:computer.page.storage'),
    claude: CLAUDE_CODE_CONNECTION.display_name,
    check: t('computers:computer.page.installation'),
    move: t('computers:computer.page.move'),
  };

  useEffect(() => {
    const last = previous.current;
    previous.current = page;
    if (initialFocus.current) {
      initialFocus.current = undefined;
      if (reveal(rootRef.current, 'keepAwake')) return;
    }
    // The workspace opens straight into this view. Let ModalShell remember
    // the opener before anything inside the dialog takes focus.
    if (workspaceId && overview && last === 'overview') return;
    const origin = (overview && last !== 'overview') || last === 'check'
      ? rootRef.current?.querySelector<HTMLButtonElement>(`[data-open="${last}"]`) : null;
    (origin ?? backRef.current)?.focus();
  }, [page, overview, workspaceId]);

  function row(key: DetailPage, icon: LucideIcon, value: ReactNode) {
    return <DetailRow icon={icon} label={labels[key]} value={value} target={key} onOpen={setPage} />;
  }

  return (
    <div ref={rootRef} className="computer-details">
      <div className="computer-details-head">
        <button ref={backRef} type="button" className="computer-details-back" onClick={overview ? onBack : () => setPage(parent)}>
          <ChevronLeft size={16} />
          <span>{overview ? backLabel ?? t('computers:computer.computers') : labels[parent]}</span>
        </button>
        {overview && (
          <div className="flex items-center gap-3">
            {index && !backLabel && (
              <span className="computer-rail-count">
                {t('computers:computer.card.position', { n: railOrdinal(index), total: railOrdinal(total) })}
              </span>
            )}
            <button className="computer-more" type="button" data-open="manage"
              aria-label={labels.manage} onClick={() => setPage('manage')}>
              <Ellipsis size={19} />
            </button>
          </div>
        )}
      </div>

      {overview ? (
        <>
          <header className="computer-summary">
            <MachineArt art={machineArtOf(computer)} state={machineStateOf(computer, isComputerPreparing(computer))}
              label={system} {...hostedSize(computer)} brand={providerLabel(computer.kind, t)} />
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <h2>{computer.name}</h2>
                <RolePills computer={computer} />
                {thisMac && <span className="text-xs">{t('computer.remoteControl.thisMacBadge', 'This Mac')}</span>}
              </div>
              <div className="computer-summary-facts">
                <ComputerStatusIndicator computer={computer} glyphSize={10} />
                <span>{system}</span>
                {typeof computer.workspace_count === 'number' && <span className="computer-summary-count">{t('computer.workspaceCount', { count: computer.workspace_count })}</span>}
              </div>
            </div>
            <PowerButton computer={computer} actions={actions} />
          </header>
          <ComputerNotes computer={computer} thisMac={thisMac} variant="overview" prepareHintId={prepareHintId}
            fix={remedy && (
              <>
                <StartFailureAction computer={computer} thisMac={thisMac} actions={actions} />
                {/* The way on for a machine no try will ever set up. */}
                {remedy === 'retry' && !!computer.workspace_count && total > 1 && (
                  <Button size="sm" variant="outline" data-open="move" onClick={() => setPage('move')}>
                    {t('computers:computer.page.move')}
                  </Button>
                )}
              </>
            )}
            onKeepAwake={() => {
              initialFocus.current = 'keepAwake';
              setPage('connection');
            }}
            onSeeWhy={() => setPage('connection')}
            onMove={() => actions.move()} />
        </>
      ) : <h2 className="computer-page-title">{labels[page]}</h2>}

      {page === 'dependencies' && (
        canInspectSystem
          ? <SystemDependencies id={computer.computer_id} />
          : <p role="status">{t('computers:computer.dependencies.offline')}</p>
      )}
      {page === 'runtime' && profile && !upgrading && <RuntimeSetting computer={computer} />}
      {(overview || page === 'runtime' || page === 'check' || browserPage) && (upgrading || phase === 'failed') && (
        <p role={phase === 'failed' ? 'alert' : 'status'} className="computer-detail-copy">
          {t(`computer.options.${phase ?? 'preparing'}`)}
        </p>
      )}
      {computer.ssh?.runtime_note && (overview || page === 'runtime' || page === 'check') && (
        <RuntimeUpdateNote note={computer.ssh.runtime_note} />
      )}
      {canCheck && (overview || page === 'check' || page === 'runtime' || browserPage) && (
          <RuntimeHealth key={computer.computer_id + computer.status + profile} id={computer.computer_id} windows={isWindows(computer.ssh)}
            browserEnabled={computer.status === 'running' ? browserHere : undefined} browserPage={browserPage}
            overview={page !== 'check'} onReview={() => { setCheckFrom(page); setPage('check'); }} />
      )}
      {page === 'runtime' && (!phase || phase === 'failed') && computer.status === 'running' && profile && (
        <RuntimeOptions key={[computer.computer_id, profile, ...(computer.ssh?.runtime_options ?? [])].join('/')}
          computer={computer} />
      )}
      {page === 'runtime' && workspace && <PackageManager {...workspace} />}
      {(page === 'check' || page === 'runtime') && !canCheck && computer.ssh && !upgrading && (
        <ComputerNotes computer={computer} thisMac={thisMac} variant="overview" prepareHintId={prepareHintId} />
      )}

      {overview && (
        <div className="computer-links settings-content">
          <SettingsGroup title={t('computers:computer.page.environment')}>
            {!profile && workspace && row('runtime', SquareTerminal, null)}
            {profile && computer.status !== 'starting' && row('runtime', SquareTerminal,
              computer.ssh?.runtime_options?.length ? t('computer.options.custom') : profile === 'full' ? t('computer.ssh.full') : t('computer.ssh.minimal'))}
            {canInspectSystem && row('dependencies', PackageSearch, null)}
            {browserHere && row('browser', AppWindow, quality.label(quality.value))}
            <ComputerClaudeCode computerId={computer.computer_id} actions={actions}
              summary={status => row('claude', Terminal, status)} />
          </SettingsGroup>
          <SettingsGroup title={t('computers:computer.page.computer')}>
            {computer.ssh && row('connection', Network, computer.ssh.helper
              ? t('computer.remoteControl.asAccount', { account: computer.ssh.username })
              : t('computers:computer.page.login', { user: computer.ssh.username }))}
            {row('storage', HardDrive, disk
              ? <span style={{ color: diskLevelColor(disk.level) }}>{formatBytes(disk.used_bytes, locale)} / {formatBytes(disk.total_bytes, locale)}</span>
              : t('computers:computer.disk.unknown'))}
            {row('system', Cpu, summary || system)}
          </SettingsGroup>
        </div>
      )}

      {page === 'move' && <MoveWorkspaces computer={computer} onMove={actions.moveWorkspace} />}
      {page === 'manage' && (
        <section className="computer-details-actions">
          <div className="flex flex-wrap items-center gap-2">
            <EditableName name={computer.name} onCommit={actions.rename} />
            <RolePills computer={computer} />
          </div>
          {computer.is_primary && <p className="computer-detail-copy">{t('computer.primaryBadgeTitle')}</p>}
          <div className="flex flex-wrap items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => actions.move()}
              disabled={isComputerPreparing(computer) || !!specChange || computer.status === 'deleted'}>
              {t('computers:computer.move.entry')}
            </Button>
            {computer.kept && !moving && (
              <Button variant="outline" size="sm" onClick={() => actions.move(true)} disabled={!!specChange}>
                {t('computers:computer.move.entryBack')}
              </Button>
            )}
            {computer.kind === 'daytona' && computer.status === 'stopped' && computer.provider_ref && (
              <Button variant="outline" size="sm" disabled={actions.powerBusy || !!specChange || moving}
                onClick={() => actions.power('archive')}>
                {t('computers:computer.overview.archive')}
              </Button>
            )}
          </div>
          {computer.kept && !moving && (
            <p className="computer-detail-copy">{t('computers:computer.move.oldKept', { date: monthDay(new Date(computer.kept.until), locale) })}</p>
          )}
          {removeHeld === 'preparing' && (
            <ComputerNotes computer={computer} thisMac={thisMac} variant="overview" prepareHintId={prepareHintId} />
          )}
          {removable && (
            <div className="computer-details-rarer">
              {!computer.is_primary && (
                <MakePrimaryButton
                  movingHome={actions.movingHome}
                  disabled={actions.makePrimaryHeld || !!specChange || moving || home.held !== null}
                  onClick={actions.makePrimary}
                  describedBy={primaryUnreachable && !actions.movingHome ? primaryHintId : undefined}
                />
              )}
              <Button
                variant="ghost"
                size="sm"
                className="ml-auto"
                onClick={actions.remove}
                disabled={!!removeHeld}
                // A preparing computer already says why, in its own hint.
                aria-describedby={removeHeld === 'preparing' ? prepareHintId : removeHint ? removeHintId : undefined}
              >
                {t('computers:computer.remove', 'Remove')}
              </Button>
            </div>
          )}
          {/* Under the buttons, so its arriving moves none of them. */}
          {removable && primaryUnreachable && !actions.movingHome && (
            <p id={primaryHintId} className="computer-details-hint">
              {t('computers:computer.makePrimary.unreachable', "You can make it primary once it's connected.")}
            </p>
          )}
          {primaryDropped && (
            <p className="computer-details-hint" data-testid="computer-primary-dropped">
              {t('computers:computer.makePrimary.dropped', "{{name}} wasn't made primary. {{reason}}", {
                name: computer.name,
                reason: primaryDropped.error?.message ?? '',
              }).trim()}
            </p>
          )}
          {removeHint && (
            <p id={removeHintId} className="computer-details-hint">
              {removeHint}
            </p>
          )}
        </section>
      )}
      {page === 'system' && (
        <>
          {workspace && <WorkspaceStats {...workspace} />}
          <MachineFacts computer={computer} onChangeSpec={actions.changeSpec} />
          <ComputerSpecRows computer={computer} spec={false}>
            {!managesSpec && computer.root_dir && (
              <div>
                <dt>{t('computers:computer.machine.folder')}</dt>
                <dd className="break-all">{computer.root_dir}</dd>
              </div>
            )}
          </ComputerSpecRows>
          {managesSpec && computer.is_always_on && (
            <dl className="computer-card-spec">
              <ToggleRow label={t('computers:computer.alwaysOn')} checked onChange={actions.turnOffAlwaysOn}
                disabled={actions.alwaysOnBusy || isTransitional || computer.status === 'deleted'} />
            </dl>
          )}
        </>
      )}
      {page === 'connection' && (
        <>
          <ComputerFacts computer={computer} showProvider={showProvider} />
          <ComputerNotes computer={computer} thisMac={thisMac} variant="details" prepareHintId={prepareHintId}
            onKeepAwake={() => reveal(rootRef.current, 'keepAwake')} />
          <ComputerConnection computer={computer} />
        </>
      )}
      {page === 'claude' && <ComputerClaudeCode computerId={computer.computer_id} actions={actions} />}
      {page === 'browser' && browserHere && (
        <>
          <BrowserQualitySetting computer={computer} />
          {computer.browser?.window_available && <BrowserWindowSetting computer={computer} />}
          <BrowserSigninsSetting computer={computer} />
        </>
      )}
      {page === 'storage' && (
        <>
          <DiskUsageText disk={disk} />
          {disk && <DiskBar disk={disk} className="mt-2" />}
          <StorageBreakdown computer={computer} />
          {!managesSpec && (
            <dl className="computer-card-spec">
              <ToggleRow label={t('computers:computer.filesBackup.label')} checked={computer.files_backup !== false}
                onChange={() => actions.setFilesBackup(computer.files_backup === false)}
                disabled={actions.filesBackupBusy || computer.status === 'deleted'} />
            </dl>
          )}
        </>
      )}
    </div>
  );
}

type DetailPage = 'overview' | 'move' | 'manage' | 'runtime' | 'dependencies' | 'browser' | 'claude' | 'storage' | 'connection' | 'system' | 'check';

function DetailRow({ icon: Icon, label, value, target, onOpen }: {
  icon: LucideIcon; label: string; value: ReactNode; target: DetailPage; onOpen: (page: DetailPage) => void;
}) {
  return (
    <button type="button" className="settings-machine" data-open={target} onClick={() => onOpen(target)}>
      <span className="settings-machine-icon" aria-hidden="true"><Icon /></span>
      <span className="settings-machine-text">
        <span className="settings-machine-label">{label}</span>
      </span>
      <span className="computer-detail-value">{value}</span>
      <ChevronRight className="settings-row-chevron" aria-hidden="true" />
    </button>
  );
}

/** The workspaces on it, each with the way to another computer. */
function MoveWorkspaces({ computer, onMove }: { computer: Computer; onMove: MachineActions['moveWorkspace'] }) {
  const { t } = useTranslation();
  const { data, isPending, isError } = useAllWorkspaces({ enabled: true });
  const workspaces = (data?.workspaces ?? []).filter((w) => w.computer_id === computer.computer_id);
  if (isPending) return <Loader size={14} />;
  if (isError) return <p role="alert" className="computer-detail-copy">{t('computers:computer.removeWorkspacesFailed')}</p>;
  if (!workspaces.length) return <p className="computer-detail-copy">{t('computers:computer.page.moveNone')}</p>;
  return (
    <>
      <p className="computer-detail-copy">{t('computers:computer.page.moveHint')}</p>
      <div className="computer-links settings-content">
        <SettingsGroup>
          {workspaces.map((w) => (
            <button key={w.workspace_id} type="button" className="settings-machine" onClick={() => onMove(w)}>
              <span className="settings-machine-icon" aria-hidden="true"><Folder /></span>
              <span className="settings-machine-text">
                <span className="settings-machine-label">{w.name}</span>
              </span>
              <span className="computer-detail-value">{t('computers:computer.page.moveOne')}</span>
              <ChevronRight className="settings-row-chevron" aria-hidden="true" />
            </button>
          ))}
        </SettingsGroup>
      </div>
    </>
  );
}

/**
 * What the machine is: its system, processor and memory. A hosted one is
 * sized by its spec, so its spec leads its numbers, with the way to change
 * it; a machine the user brings says them itself as it starts, and a row it
 * has not said is left out.
 */
function MachineFacts({ computer, onChangeSpec }: { computer: Computer; onChangeSpec: () => void }) {
  const { t } = useTranslation();
  const managesSpec = providerManagesSpec(computer.kind);
  const { data } = useComputerProviders({ enabled: managesSpec });
  const rows: { key: string; label: string; value: string }[] = [];
  const add = (key: string, label: string, value: string | null | undefined) => {
    if (value) rows.push({ key, label, value });
  };
  const gb = (count: number) => t('computers:computer.machine.gb', '{{count}} GB', { count });
  const ssh = computer.kind === 'ssh' ? computer.ssh : computer.kind === 'local' ? localMachine(computer) : null;
  if (ssh) {
    add('system', t('computers:computer.machine.system', 'System'), ssh.distro || systemName(ssh.os));
    add('processor', t('computers:computer.machine.processor', 'Processor'), ssh.cpu || ssh.arch);
    add('cores', t('computers:computer.machine.cores', 'Cores'), ssh.cores ? String(ssh.cores) : null);
    add('memory', t('computers:computer.machine.memory', 'Memory'), ssh.memory_bytes ? gb(Math.round(ssh.memory_bytes / 2 ** 30)) : null);
  } else {
    const spec = effectiveSize(computer, data?.providers.find((p) => p.kind === computer.kind)?.tiers);
    add('system', t('computers:computer.machine.system', 'System'), 'Linux');
    add('processor', t('computers:computer.machine.processor', 'Processor'), spec && t('workspace.tierFact.cpu', '{{count}} vCPU', { count: spec.cpu }));
    add('memory', t('computers:computer.machine.memory', 'Memory'), spec && gb(spec.memory_gib));
  }
  const row = ({ key, label, value }: (typeof rows)[number]) => (
    <div key={key}>
      <dt>{label}</dt>
      <dd title={value}>
        <span>{value}</span>
      </dd>
    </div>
  );
  // The system first, then the spec that sizes what follows it.
  return (
    <dl className="computer-card-spec computer-details-machine">
      {rows.filter((r) => r.key === 'system').map(row)}
      <SpecRow computer={computer} onChangeSpec={onChangeSpec} />
      {rows.filter((r) => r.key !== 'system').map(row)}
    </dl>
  );
}

/** The system `uname -s` names, as its maker does. */
function systemName(os: string | null | undefined): string | null {
  if (os === 'Darwin') return 'macOS';
  return os || null;
}

/** Why Remove is held, null when the server would take the request. */
type RemoveBlock = 'preparing' | 'moving' | 'specChange' | 'starting' | 'stopping' | 'busy';

function removeBlock(computer: Computer, busy: boolean): RemoveBlock | null {
  if (isComputerPreparing(computer)) return 'preparing';
  if (isComputerMoveRunning(computer.move)) return 'moving';
  if (activeSpecChange(computer)) return 'specChange';
  if (computer.status === 'creating' || computer.status === 'starting') return 'starting';
  if (computer.status === 'stopping') return 'stopping';
  // A power request in flight lands as 'starting' or 'stopping' a moment
  // later, and a removed row is about to leave the list: neither needs words.
  if (busy || computer.status === 'deleted') return 'busy';
  return null;
}

/** The line under a held Remove. A preparing computer has its own hint already. */
function removeBlockHint(t: Translate, block: RemoveBlock, computer: Pick<Computer, 'kind'>): string | null {
  switch (block) {
    case 'moving':
      return t('computers:computer.removeBlocked.moving');
    case 'specChange':
      return t('computers:computer.removeBlocked.specChange', 'You can remove it once the spec change finishes.');
    case 'starting':
      return statusIsConnection(computer)
        ? t('computers:computer.removeBlocked.connecting', 'You can remove it once it has connected.')
        : t('computers:computer.removeBlocked.starting', 'You can remove it once it has started.');
    case 'stopping':
      return statusIsConnection(computer)
        ? t('computers:computer.removeBlocked.disconnecting', 'You can remove it once it has disconnected.')
        : t('computers:computer.removeBlocked.stopping', 'You can remove it once it has stopped.');
    default:
      return null;
  }
}

/**
 * The name, editable in place. Enter or blur saves; Escape backs out. A name
 * another of the user's computers has comes back to the field, saying so, or
 * to a toast once the details are leaving: Back and Close blur it, which saves.
 */
function EditableName({ name, onCommit }: { name: string; onCommit: (name: string) => Promise<void> }) {
  const { t } = useTranslation();
  const [editing, setEditing] = useState(false);
  const [draft, setDraft] = useState(name);
  // Why the server refused the draft as it stands; cleared by any edit.
  const [refusal, setRefusal] = useState<string | null>(null);
  const inputRef = useRef<HTMLInputElement>(null);
  // Bumped by every save and every keystroke, so a refusal that lands after
  // the user typed another name does not put the refused one back over it.
  const request = useRef(0);
  // Whether the field can still say a refusal: the details fade out on Back
  // or Close while the rename those sent is still out.
  const present = useIsPresent();
  const shown = useRef(false);
  useEffect(() => {
    shown.current = present;
    return () => {
      shown.current = false;
    };
  }, [present]);

  useEffect(() => {
    if (!editing) return;
    inputRef.current?.focus();
    inputRef.current?.select();
  }, [editing]);

  const backOut = () => {
    setDraft(name);
    setRefusal(null);
    setEditing(false);
  };

  const save = () => {
    setEditing(false);
    const next = draft.trim();
    if (!next || next === name) return;
    const ticket = ++request.current;
    // Any other refusal is told by the rename's own toast.
    onCommit(next).catch((err: unknown) => {
      const taken = computerNameTakenMessage(err, t);
      if (!taken || ticket !== request.current) return;
      if (!shown.current) {
        toast({ variant: 'destructive', title: t('computer.renameFailed', 'Could not rename computer'), description: taken });
        return;
      }
      setDraft(next);
      setRefusal(taken);
      setEditing(true);
    });
  };

  if (editing) {
    return (
      <div className="flex min-w-0 flex-col gap-1">
        <NameRefusal refusal={refusal} edge="var(--color-border-default)">
          {(field, borderColor) => (
            <input
              ref={inputRef}
              value={draft}
              maxLength={COMPUTER_NAME_MAX}
              aria-label={t('computers:computer.renameLabel', 'Computer name')}
              {...field}
              className="computer-card-name min-w-0 w-full rounded border bg-transparent px-1.5 py-0.5"
              style={{ borderColor, color: 'var(--color-text-primary)', backgroundColor: 'var(--color-bg-input)' }}
              onChange={(e) => {
                request.current += 1;
                setDraft(e.target.value);
                setRefusal(null);
              }}
              // Left with the refused name still standing, the field backs out.
              onBlur={refusal ? backOut : save}
              onKeyDown={(e) => {
                if (e.key === 'Enter') {
                  e.preventDefault();
                  // Enter on a refused name keeps the field and its reason.
                  if (!refusal) save();
                } else if (e.key === 'Escape') {
                  // Claimed here so the dialog around it stays open.
                  e.preventDefault();
                  backOut();
                }
              }}
            />
          )}
        </NameRefusal>
      </div>
    );
  }
  return (
    <span className="group/name flex items-center gap-1 min-w-0">
      <span className="computer-card-name truncate">
        {name}
      </span>
      <button
        type="button"
        className="-m-1 shrink-0 rounded p-2 opacity-60 hover:opacity-100 focus-visible:opacity-100"
        style={{ color: 'var(--color-text-tertiary)' }}
        aria-label={t('computers:computer.rename', 'Rename computer')}
        onClick={() => {
          setDraft(name);
          setEditing(true);
        }}
      >
        <Pencil className="h-3 w-3" />
      </button>
    </span>
  );
}

/**
 * What each workspace uses, in a box that scrolls rather than growing the
 * dialog. A reading is a `du` on the machine, so the first one takes a moment:
 * the rows fade in over the wait rather than landing all at once.
 */
function StorageBreakdown({ computer }: { computer: Computer }) {
  const query = useComputerStorage(computer.computer_id, { enabled: true });
  const shown = query.isLoading ? 'measuring' : query.isError || !query.data ? 'failed' : query.data.live ? 'rows' : 'note';
  // The reading goes in as props, so the layer fading out keeps what it showed.
  return (
    <SwapCell swapKey={shown} as="div" enterDuration={DURATION.enter}>
      <StorageReading computer={computer} data={query.data} isLoading={query.isLoading} isError={query.isError} />
    </SwapCell>
  );
}

interface StorageReadingProps {
  computer: Pick<Computer, 'kind' | 'status'>;
  data: ReturnType<typeof useComputerStorage>['data'];
  isLoading: boolean;
  isError: boolean;
}

function StorageReading({ computer, data, isLoading, isError }: StorageReadingProps) {
  const { t } = useTranslation();
  const locale = useLocale();

  if (isLoading) {
    return (
      <div className="flex items-center gap-2 py-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        <Loader size={12} className="text-(--color-accent-primary)" />
        {t('computers:computer.disk.measuring', 'Measuring')}
      </div>
    );
  }
  if (isError || !data) {
    return (
      <p className="py-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('computers:computer.disk.breakdownFailed', 'Could not read storage right now.')}
      </p>
    );
  }
  if (!data.live) {
    // A running machine answers stored readings only when it cannot measure:
    // a failed read if it ever reported a disk, a machine that never measures
    // (no storage quota) if not. Neither is fixed by starting it.
    return (
      <p className="py-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {computer.status !== 'running'
          ? statusIsConnection(computer)
            ? t('computers:computer.disk.connectForBreakdown', 'What each workspace uses shows once it is connected.')
            : t('computers:computer.disk.startForBreakdown', 'Start the computer to see what each workspace uses.')
          : data.disk
            ? t('computers:computer.disk.breakdownFailed', 'Could not read storage right now.')
            : t('computers:computer.disk.breakdownUnavailable', "This computer doesn't report storage by workspace.")}
      </p>
    );
  }
  const rows = [...data.workspaces].sort((a, b) => b.bytes - a.bytes);
  return (
    <ul className="computer-details-storage" aria-label={t('computers:computer.disk.breakdown', 'By workspace')}>
      {rows.map((w) => (
        <li key={w.workspace_id}>
          <span className="truncate">{w.name}</span>
          <span className="shrink-0 tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>{formatBytes(w.bytes, locale)}</span>
        </li>
      ))}
      {data.other_bytes > 0 && (
        <li>
          <span className="truncate" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('computers:computer.disk.other', 'System, caches and shared files')}
          </span>
          <span className="shrink-0 tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>{formatBytes(data.other_bytes, locale)}</span>
        </li>
      )}
    </ul>
  );
}

export default ComputerDetails;
