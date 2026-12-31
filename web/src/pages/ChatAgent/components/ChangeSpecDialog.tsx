import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AnimatePresence } from '@/lib/framer';
import { Button } from '@/components/ui/button';
import { Loader } from '@/components/ui/loader';
import { ModalShell } from '@/components/ui/ModalShell';
import { useLocale } from '@/hooks/useLocale';
import type { Computer, ComputerDisk, ComputerProviderOption, ComputerSize, ResourceTier, WorkspaceQuota } from '@/types/api';
import { TierRadioGroup } from './tierRadioGroup';
import { customSize, isLargerTier, knownTier, needsBiggerPlan, normalizeTier, sizeBlockReason, sizeOf, tierLabel } from './tierUi';
import { DiskBar, diskUsageLabel, isDiskAlertLevel, roomierSize } from './computerDiskUi';
import { specErrorFiles, type SpecError } from './specErrors';
import { specChangeEffect } from './specChangeEffect';
import { activeSpecChange, effectiveSize, specChangeLabel } from './specChangeUi';
import { PlanUpgradeHint } from './planUpgradeHint';
import { useTierPick } from './tierPick';
import type { SpecRequest } from '../hooks/computerPanelStore';
import { CreditsPerHour, sameSpec, SizeRefusal, specName, SpecPicker, tierOfSpec } from './specPicker';
import { providerLabel } from './providerUi';
import { AllowanceMeter } from './AllowanceMeter';
import { fitAllowance, shortName, stopsFirst } from './computerAllowance';
import { MachinePreview, MachineStage } from './machineArt/MachinePreview';
import type { MachinePart } from './machineArt/HostedMachine';
import { hostedPreview } from './machineArt/machine';

type SpecTarget = Partial<Pick<Computer, 'computer_id'>> & Pick<Computer, 'name' | 'kind' | 'resource_tier' | 'status' | 'disk' | 'spec_change' | 'spec'>;

interface ChangeSpecDialogProps {
  target: SpecTarget | null;
  onClose: () => void;
  /** Called with a named size, or the numbers of one of the user's own, and
   *  the computer to stop first, for room on the plan. */
  onSubmit: (size: ResourceTier | ComputerSize, stopFirst: Computer | null) => void;
  /** The request is in flight. It answers once the change is accepted, so this is brief. */
  busy: boolean;
  /** Per-tier count quotas (platform mode only); null/undefined hides the capacity hint. */
  quota?: WorkspaceQuota | null;
  /**
   * The computer's provider as offered now, which decides the sizes shown.
   * Unknown, or a provider no longer offered, shows the base ladder.
   */
  provider?: ComputerProviderOption | null;
  /** Every computer of the user's, for what the plan's totals already hold. */
  computers?: readonly Computer[];
  /** The last refusal, shown inline so a list of files can be read and acted on. */
  error?: SpecError | null;
  /** Opened over the Computers dialog, which steps back and keeps the page dimmed. */
  stacked?: boolean;
  /** What the opener needs: its size is picked to start with where the plan
   *  allows it, and where the plan keeps it closed, the hint says why and
   *  links the plan page that comes back. */
  request?: SpecRequest | null;
  /** The page under the dialog holds nothing to lose: the plan page opens in its tab. */
  planInPlace?: boolean;
}

/**
 * Change a computer's resource tier. The machine is backed up and recreated,
 * which is slow and touches every workspace on it, so the dialog says so, and
 * what the change keeps, before the click and keeps saying so while it runs. The change runs on the
 * server, so its progress comes from the row: closing the dialog stops
 * nothing, and reopening it shows the same change still going.
 *
 * The panel is mounted per opening, inside `AnimatePresence`, so it leaves
 * with the last target it showed rather than an empty one.
 */
function ChangeSpecDialog({ target, ...rest }: ChangeSpecDialogProps) {
  return <AnimatePresence>{target && <ChangeSpecPanel target={target} {...rest} />}</AnimatePresence>;
}

function ChangeSpecPanel({
  target,
  onClose,
  onSubmit,
  busy,
  quota: planQuota,
  provider,
  computers,
  error,
  stacked = false,
  request = null,
  planInPlace = false,
}: Omit<ChangeSpecDialogProps, 'target'> & { target: SpecTarget }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const titleId = useId();
  const { currentTier, offer, quota, tier, setPicked } = useTierPick(target, provider, planQuota, request?.tier ?? null);
  // Where the provider runs sizes of the user's own, the dials stand in for
  // the list, and the numbers picked are the pick.
  const sizes = provider?.sizes;
  const now = effectiveSize(target, offer.specs);
  const [ownSpec, setOwnSpec] = useState<ComputerSize | null>(null);
  const [part, setPart] = useState<MachinePart | null>(null);
  // A disk running low needs the next disk, not the next named size's CPU and memory too.
  const seed = isDiskAlertLevel(target.disk?.level) && tier !== request?.tier
    ? roomierSize(sizeOf(offer.specs, currentTier), sizes, offer, quota) : null;
  const spec = ownSpec ?? seed ?? (tier === currentTier ? now : sizeOf(offer.specs, tier));
  // A provider of named sizes only keeps the list, beside the same stage.
  const staged = !!now && !!spec;
  const dials = staged && !!sizes;
  const usedGib = target.disk ? target.disk.used_bytes / 1024 ** 3 : null;
  const unchanged = staged ? sameSpec(now, spec) : tier === currentTier;
  const isRunning = target.status === 'running';
  // For a user whose computers are held to totals, what the new size comes to,
  // against the size the row holds, which the server counts.
  const fit = planQuota?.allowance && computers && spec && !unchanged
    ? fitAllowance(planQuota.allowance, computers, spec, { computer_id: target.computer_id ?? '', status: target.status, spec: target.spec ?? now }) : null;
  const stop = stopsFirst(fit);
  const errorFiles = specErrorFiles(error?.files, t, locale);
  const change = activeSpecChange(target);
  // The box it becomes: the size picked, or the one a running change moves to.
  const shownTier = change ? normalizeTier(change.target_tier) : tier;
  // A bigger tier the plan keeps closed can't be picked here, so the dialog
  // points to where that is decided instead of leaving a dead end. Only where
  // a bigger plan opens it: a plan at the top size is not told to upgrade.
  const planLimited =
    !change && ((!!fit?.block && !stop && !!planQuota?.allowance?.can_grow) ||
    offer.tiers.some((id) => isLargerTier(offer.specs, id, currentTier) && needsBiggerPlan(quota, id)));
  // The row is the only witness to where the change is. It reads 'starting'
  // from before the backup until the new sandbox is up, so that one phase
  // covers both; 'running' is the moment before the machine is claimed.
  const phase = !change
    ? null
    : isRunning
      ? t('computers:computer.spec.phaseBackup', 'Backing up every workspace on this computer.')
      : target.status === 'starting' || target.status === 'creating'
        ? t('computers:computer.spec.phaseRebuild', 'Backing up your files and applying the {{tier}} spec.', {
            tier: tierLabel(t, normalizeTier(change.target_tier)),
          })
        : t('computers:computer.spec.phaseApply', 'Applying the new spec.');

  const refused = error && !busy && !change ? error : null;
  const upgrade = planLimited && (
    <PlanUpgradeHint
      lead={request && needsBiggerPlan(quota, request.tier)
        ? t(request.leadKey)
        : t('computers:computer.spec.planLimited', 'Need a bigger spec than your plan includes?')}
      planUrl={request?.planUrl ?? undefined}
      inPlace={planInPlace}
    />
  );
  const footer = (
    <div className="flex flex-wrap items-center justify-end gap-2">
      {staged && refused && <SizeRefusal>{refused.message}</SizeRefusal>}
      {staged && !refused && upgrade && <div className="me-auto max-sm:basis-full">{upgrade}</div>}
      <Button type="button" variant="ghost" onClick={onClose} disabled={busy}>
        {change ? t('common.close', 'Close') : t('common.cancel')}
      </Button>
      {!change && (
        <Button
          type="button"
          onClick={() => {
            const named = staged ? tierOfSpec(offer, spec) : knownTier(tier);
            const size = named ?? spec;
            if (size) onSubmit(size, stop);
          }}
          disabled={busy || unchanged || (dials && sizeBlockReason(offer, quota, spec) !== null) || (!!fit?.block && !stop)}
          aria-busy={busy}
          data-computer-power={stop ? '' : undefined}
        >
          {busy ? t('computers:computer.spec.applying', 'Applying...')
            : stop ? t('computers:computer.allowance.stopAndChange', 'Stop {{name}} and change size', { name: shortName(stop.name) })
            : staged ? t('computers:computer.spec.applySize', 'Change size') : t('computers:computer.spec.apply', 'Back up and change spec')}
        </Button>
      )}
    </div>
  );

  return (
    <ModalShell
      labelId={titleId}
      title={staged ? t('computers:computer.spec.sizeTitle', 'Size of {{name}}', { name: target.name }) : t('computers:computer.spec.title', 'Change spec for {{name}}', { name: target.name })}
      subtitle={staged ? undefined :
        <>
          {specChangeEffect(t, isRunning, provider)}
          {!provider?.keeps_disk_on_resize && (
            <>
              {' '}
              {t('computers:computer.spec.gitNotKept', 'Unpushed git commits, branches and stashes on this computer are not kept.')}
            </>
          )}
        </>
      }
      onClose={onClose}
      closeDisabled={busy}
      width={staged ? 'table' : 'standard'}
      density="form"
      stacked={stacked}
      footer={footer}
    >
      {staged && !change ? (
        <div className="spec-form" data-refused={refused ? '' : undefined}>
          <div className="spec-form-grid" inert={busy}>
            <MachineStage brand={providerLabel(target.kind, t)} name={specName(t, offer, spec)} spec={spec} part={part} on={isRunning} foot={<CreditsPerHour cost={planQuota?.running_cost} kind={target.kind} spec={spec} now={now} />} />
            <div className="spec-form-side">
              {sizes ? (
                <SpecPicker offer={offer} sizes={sizes} value={spec} onChange={setOwnSpec} current={now} usedGib={usedGib} quota={quota} currentTier={currentTier} onPart={setPart} />
              ) : (
                <>
                  <TierRadioGroup offer={offer} value={tier} onChange={setPicked} quota={quota} currentTier={currentTier}
                    label={customSize(currentTier) ? t('computers:computer.spec.now', 'Computer spec, now {{size}}', { size: tierLabel(t, currentTier) }) : t('computer.tierLabel', 'Computer spec')} />
                  {target.disk && <DiskUse disk={target.disk} />}
                </>
              )}
              {fit && <AllowanceMeter fit={fit} />}
              {refused && errorFiles.length > 0 ? (
                <ul className="spec-effects spec-refused-files" tabIndex={0}>
                  {errorFiles.map((line) => <li key={line}>{line}</li>)}
                </ul>
              ) : (
                <SizeEffects running={isRunning} keepsDisk={!!provider?.keeps_disk_on_resize} />
              )}
            </div>
          </div>
        </div>
      ) : (
        <MachinePreview machine={hostedPreview(t, target.kind, offer, shownTier)} />
      )}
      {target.disk && !(staged && !change) && <DiskUse disk={target.disk} />}
      {change ? (
        <div
          className="flex items-start gap-2 rounded-md px-3 py-2.5 text-sm"
          role="status"
          aria-live="polite"
          data-testid="spec-change-progress"
          style={{ backgroundColor: 'var(--color-bg-card)', color: 'var(--color-text-primary)' }}
        >
          <Loader size={14} className="mt-0.5 text-(--color-accent-primary)" />
          <div className="flex flex-col gap-0.5">
            <span className="font-medium">{specChangeLabel(t, change)}</span>
            <span className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
              {phase}{' '}
              {t('computers:computer.spec.progressHint', 'This can take a few minutes. You can close this dialog; the change keeps running.')}
            </span>
          </div>
        </div>
      ) : !staged && (
        <TierRadioGroup
          offer={offer}
          value={tier}
          onChange={setPicked}
          label={t('computer.tierLabel', 'Computer spec')}
          quota={quota}
          currentTier={currentTier}
        />
      )}
      {!staged && upgrade}
      {refused && !staged && (
        <div
          role="alert"
          className="rounded-md px-3 py-2 text-sm"
          style={{ backgroundColor: 'var(--color-loss-soft)', color: 'var(--color-text-primary)' }}
        >
          <p>{refused.message}</p>
          {errorFiles.length > 0 && (
            <ul className="mt-1.5 list-disc pl-5 text-xs font-mono break-all" style={{ color: 'var(--color-text-secondary)' }}>
              {errorFiles.map((line) => <li key={line}>{line}</li>)}
            </ul>
          )}
        </div>
      )}
    </ModalShell>
  );
}

/** How full its disk is, which a smaller size has to hold. */
function DiskUse({ disk }: { disk: ComputerDisk }) {
  const { t } = useTranslation();
  const locale = useLocale();
  return (
    <div className="flex flex-col gap-1.5">
      <DiskBar disk={disk} />
      <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {diskUsageLabel(t, disk, locale)}
      </span>
    </div>
  );
}

/** What changing the size does to the computer, in the order it matters. Where
 *  it `keepsDisk`, the whole disk moves at once, whether or not it is running. */
function SizeEffects({ running, keepsDisk }: { running: boolean; keepsDisk: boolean }) {
  const { t } = useTranslation();
  const effect = keepsDisk
    ? running
      ? t('computers:computer.spec.effectMovedRunning', 'The computer moves to the new size and restarts. Its workspaces are unavailable for a minute or two.')
      : t('computers:computer.spec.effectMovedStopped', 'The computer moves to the new size now, and cannot start for a minute or two.')
    : running
      ? t('computers:computer.spec.effectRunning', 'The computer is rebuilt at the new size. Its workspaces are unavailable for a few minutes.')
      : t('computers:computer.spec.effectStopped', 'The computer is rebuilt at the new size the next time it starts.');
  return (
    <div className="spec-effects" data-testid="size-effects">
      <p>{effect}</p>
      <p>
        <b>{t('computers:computer.spec.kept', 'Kept:')}</b>{' '}
        {keepsDisk
          ? t('computers:computer.spec.keptDisk', 'your files, installed programs and git history.')
          : t('computers:computer.spec.keptWhat', 'the files in your workspaces, backed up first.')}
      </p>
      <p>
        <b>{t('computers:computer.spec.lost', 'Not kept:')}</b>{' '}
        {keepsDisk
          ? t('computers:computer.spec.lostWithDisk', 'running apps, temporary files, and data stored in Docker.')
          : t('computers:computer.spec.lostWhat', 'installed packages, caches, running apps, and unpushed git commits, branches and stashes.')}
      </p>
    </div>
  );
}

export default ChangeSpecDialog;
