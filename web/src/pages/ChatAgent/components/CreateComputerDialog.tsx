/**
 * Create a computer: a name, where it runs, and its spec, under a drawing of
 * the machine that follows the picks.
 *
 * Opened over the Computers dialog, which owns the request and brings the
 * new card to the middle of its rail once it lands. Mounted only while open, so every opening starts
 * from a blank form. The provider and the tier are locked by plan the same
 * way, and either lock brings up the same way out as the spec dialog. At the
 * plan's computer cap only a machine the user brings is left open, and the
 * Computers dialog opens this form only when one is. In the desktop app the
 * Mac or PC it runs on leads the choices, added by remote control as an SSH
 * computer.
 */
import { useEffect, useId, useRef, useState, type FormEvent } from 'react';
import { Trans } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { ModalShell } from '@/components/ui/ModalShell';
import { isPlatformMode } from '@/config/hostMode';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useLocale } from '@/hooks/useLocale';
import { clientOs } from '@/lib/clientOs';
import { appOnPc, isDesktopShell } from '@/lib/desktop';
import { useHereT } from '@/lib/hereT';
import { DesktopDownloadLink } from '@/pages/Plugins/components/DesktopDownloadLink';
import type { Computer, ComputerCreate, ComputerProviderOption, ComputerSize, ResourceTier, WorkspaceQuota } from '@/types/api';

import { useComputerProviders, useComputers } from '../hooks/useComputers';
import { serverTakesRemoteControl, serverTakesWindows, useThisMacAvailability } from '../hooks/useRemoteControl';
import { useTierQuota } from '../hooks/useTierQuota';
import { COMPUTER_NAME_MAX, nameTakenMessage, nextComputerName, sameComputerName } from '../utils/computerName';
import { neededBytes } from './computerMoveText';
import { NameRefusal } from './computerParts';
import { SshSetup } from './sshSetup';
import { useSshSetup } from './sshSetupState';
import { RemoteControlActionButton, RemoteControlSetup } from './remoteControlSetup';
import { CreateRefusal, ownMachineCreate } from './addComputer';
import { useAddThisMac } from './addThisMac';
import { PlanUpgradeHint } from './planUpgradeHint';
import {
  defaultProviderKind,
  isProviderLocked,
  providerLock,
  providerCountsTowardCap,
  providerLabel,
  providerManagesSpec,
  providerOptions,
  THIS_MAC_OPTION,
  thisMacOption,
  THIS_PC_OPTION,
  thisPcOption,
  type ProviderGate,
  type ThisMacCard,
} from './providerUi';
import { useProviderGate } from '../hooks/useProviderGate';
import { RadioCardGroup, type RadioCardOption } from './radioCardGroup';
import { CreditsPerHour, planTier, SizeRefusal, SpecPicker, specInRange, specName, tierOfSpec } from './specPicker';
import { MachinePreview, MachineStage } from './machineArt/MachinePreview';
import type { MachinePart } from './machineArt/HostedMachine';
import { hostedPreview, localPreview, ownPreview } from './machineArt/machine';
import { TierRadioGroup } from './tierRadioGroup';
import { AllowanceMeter } from './AllowanceMeter';
import { fitAllowance, shortName, stopsFirst } from './computerAllowance';
import {
  TIER_ORDER,
  isTierBlocked,
  countedTier,
  needsBiggerPlan,
  normalizeTier,
  offeredTiers,
  quotaForSpecChange,
  tierCapacity,
  sizeBlockReason,
  sizeOf,
  tierLabel,
} from './tierUi';

/**
 * Where the new computer comes from: the Mac or PC the app runs on, this
 * Windows PC by its command (in a browser, or an app too old to add it), another
 * machine of the user's over SSH, or a provider that runs it, null while every
 * one on offer is locked.
 */
type Source = 'thisMac' | 'pcByCommand' | 'ssh' | { hosted: string | null };

/**
 * The source from the user's pick. Derived rather than seeded: the lists and
 * the quota land after the form opens and can refetch while it is open, and a
 * pick they have since locked falls back to what is open instead of being sent
 * to earn a 403.
 */
function sourceOf(
  picked: string | null,
  providers: readonly ComputerProviderOption[],
  thisMac: ThisMacCard | null,
  pcByCommand: boolean,
  gate: ProviderGate,
): Source {
  if (picked === THIS_MAC_OPTION && thisMac === 'offered' && gate.ownMachinesRule === null) return 'thisMac';
  if (picked === THIS_PC_OPTION && pcByCommand && gate.ownMachinesRule === null) return 'pcByCommand';
  const option = providers.find((p) => p.kind === picked);
  const kind = option && !isProviderLocked(option, gate) ? option.kind : defaultProviderKind(providers, gate);
  return kind === 'ssh' ? 'ssh' : { hosted: kind };
}

/**
 * The panel's height while a pick can change its body: a hosted pick's form,
 * the spec list and the plan line under it, fits whole, and a longer body
 * (this Mac's disclosure, the SSH steps) scrolls.
 */
const FORM_HEIGHT = 800;

interface CreateComputerDialogProps {
  onClose: () => void;
  /** `stopFirst` is the computer to stop first, for room on the plan. */
  onSubmit: (body: ComputerCreate, stopFirst: Computer | null) => void;
  /** The request is in flight. */
  busy: boolean;
  /** The last refusal, already worded for the user. */
  error: string | null;
  /** The last refusal of the name itself, said under the name field. */
  nameError?: string | null;
  /** The name was edited, which answers `nameError`. */
  onNameEdit?: () => void;
  /** The computer whose mark refused the folder, one this account does not
   *  have: the user may take the folder from it. */
  takeOver?: string | null;
  /** The source picked as it opens; one not on offer falls back as any pick does. */
  initialPick?: string | null;
  /** The computer whose move this one is for. */
  moving?: MovingComputer | null;
}

/** A new cloud computer for another's move: the form keeps its name and holds what is on it. */
export interface MovingComputer {
  title: string;
  computer: Computer;
  /** It becomes the new one, so its share of the plan is the new one's. Not so for a machine of the user's own, which stays. */
  replaced: boolean;
  /** The disk its files need; null while that is not known. */
  needsBytes: number | null;
}

function CreateComputerDialog({
  onClose,
  onSubmit,
  busy,
  error,
  nameError: nameRefused = null,
  onNameEdit,
  takeOver = null,
  initialPick = null,
  moving = null,
}: CreateComputerDialogProps) {
  const t = useHereT();
  const locale = useLocale();
  const titleId = useId();
  const formId = useId();
  const nameId = useId();
  const refusalId = useId();
  // What the user typed, null until they do: the field shows the name the
  // computer would get until then.
  const [typed, setTyped] = useState<string | null>(null);
  const nameRef = useRef<HTMLInputElement>(null);
  // The computer that has the name typed, found before another is stopped for this one.
  const [nameHeldBy, setNameHeldBy] = useState<string | null>(null);
  const nameError = nameHeldBy === null ? nameRefused : nameTakenMessage(t, nameHeldBy);
  const [picked, setPicked] = useState<string | null>(initialPick);
  const [pickedTier, setPickedTier] = useState<ResourceTier>(moving ? normalizeTier(moving.computer.resource_tier) as ResourceTier : 'standard');
  const [sizeLeftToPlan, setSizeLeftToPlan] = useState(true);
  const errorRef = useRef<HTMLDivElement>(null);

  // The SSH summary makes the form taller than the dialog, so a refusal would
  // land below the fold with nothing visible changing.
  useEffect(() => {
    if (error && !busy) errorRef.current?.scrollIntoView?.({ block: 'nearest' });
  }, [error, busy]);
  // The field sits above a body that may have scrolled it away.
  useEffect(() => {
    if (nameError) nameRef.current?.focus();
  }, [nameError]);

  const { data: providerData } = useComputerProviders({ enabled: true });
  const { data: planQuota } = useTierQuota({ enabled: true });
  const isMobile = useIsMobile();
  const { data: computerList } = useComputers({ enabled: true });
  // One it is on already is Change spec's to size, and a machine of the
  // user's own is picked as the computer it is.
  const providers = (providerData?.providers ?? []).filter((p) =>
    !moving || (providerManagesSpec(p.kind) && p.kind !== moving.computer.kind));
  // One provider is no choice: the request then names none and the server
  // uses its default, as it does while the list is still loading.
  const choosesProvider = providers.length > 1;

  // A rule against machines the user brings locks their cards in place.
  const planGate = useProviderGate(planQuota);
  // One that takes another's place is not one more.
  const gate = moving?.replaced ? { ...planGate, atCap: false } : planGate;
  const { atCap } = gate;

  // This Mac, where the desktop app can pair it and this server can reach it.
  // Once a computer is this Mac the card says so instead of pairing it again,
  // so the card waits for the list to answer that. Where this server could
  // take it but this app cannot pair it, the card still shows, held, saying
  // that it takes the desktop app. The panel opens this form once it has read
  // whether this Mac is one, so the form lays out on that read, not a new one
  // that could land mid-entrance.
  // Only a cloud computer is made for a move.
  const thisMac = useThisMacAvailability({ enabled: !moving, reread: false });
  let thisMacCard: ThisMacCard | null = null;
  if (thisMac.offered) {
    if (thisMac.added !== undefined) thisMacCard = thisMac.added ? 'added' : 'offered';
  } else if (!moving && serverTakesRemoteControl(providerData)) {
    if (clientOs() === 'mac' && !isDesktopShell()) thisMacCard = 'needsApp';
  }
  // The desktop app on a PC adds it itself; a browser there, or an app too old to, gives the command.
  const pcCommandCard = !moving && !thisMacCard && !thisMac.offered && clientOs() === 'windows' && serverTakesWindows(providerData);

  const source = sourceOf(picked, providers, thisMacCard, pcCommandCard, gate);
  const hosted = typeof source === 'object' ? source.hosted : null;
  // A provider whose computer is a whole machine (the server's own), sized by
  // itself: no tiers to offer, and drawn as that machine.
  const hostedMachine = hosted !== null && !providerManagesSpec(hosted);
  // A size the picked provider does not run falls back the same way.
  const offer = offeredTiers(providers.find((p) => p.kind === hosted));
  // One that takes another's place moves in the slot that one holds.
  const quota = moving?.replaced ? quotaForSpecChange(planQuota, countedTier(offer, normalizeTier(moving.computer.resource_tier))) : planQuota;
  const needsGib = typeof moving?.needsBytes === 'number' ? moving.needsBytes / 2 ** 30 : null;
  const holds = (id: ResourceTier) => needsGib === null || (sizeOf(offer.specs, id)?.disk_gib ?? needsGib) >= needsGib;
  const open = (id: ResourceTier) => holds(id) && !isTierBlocked(tierCapacity(quota, id));
  const tier: ResourceTier =
    offer.tiers.includes(pickedTier) && open(pickedTier) ? pickedTier : moving ? offer.tiers.find(open) ?? 'standard' : 'standard';
  // Where the picked provider runs sizes of the user's own, dials stand in for
  // the list. A size its values do not hold falls back as a named one does.
  const sizes = hosted !== null ? providers.find((p) => p.kind === hosted)?.sizes : undefined;
  const [ownSpec, setOwnSpec] = useState<ComputerSize | null>(moving?.computer.spec ?? null);
  const [part, setPart] = useState<MachinePart | null>(null);
  // This PC is paired as any machine over SSH is, by a command of its own.
  const pairs = source === 'ssh' || source === 'pcByCommand';
  // Each has a pairing and a way in of its own, so nothing of one shows for the other.
  const overSsh = useSshSetup(source === 'ssh');
  const pc = useSshSetup(source === 'pcByCommand', { thisPc: true });
  const ssh = source === 'pcByCommand' ? pc : overSsh;
  // Not connected yet: its picture and name wait for the machine, and the
  // steps to reach it are all there is to do.
  const reaching = pairs && !ssh.ready;
  const addThisMac = useAddThisMac(source === 'thisMac', { adding: true });
  const mac = addThisMac.setup;
  // A machine the user brings is sized by them, so its tier is never a pick,
  // and left unnamed it goes by its hostname once it has answered.
  const own = source === 'thisMac' ? mac : pairs ? ssh : null;
  // The name a computer left unnamed gets: the source's default, numbered past
  // the user's names as the server numbers it. The field holds it until the
  // user types, and follows the source until then.
  const base = own ? own.defaultName : providers.find((p) => p.kind === (hosted ?? providers[0]?.kind))?.default_name;
  const suggested = moving ? moving.computer.name : base && computerList ? nextComputerName(base, computerList.computers.map((c) => c.name)) : null;
  const name = typed ?? suggested ?? '';
  // A cloud computer made while the user has no primary becomes their Home,
  // which the server sizes by the plan unless a size is sent, so leaving the
  // size to the plan is offered there, and is the selection until a size is
  // picked. A size picked stays picked, whatever it falls back to.
  const followsPlan =
    !moving && isPlatformMode && typeof source === 'object' && !!computerList && !computerList.computers.some((c) => c.is_primary);
  const automaticSelected = followsPlan && sizeLeftToPlan;
  // Left to the plan, what is drawn is the size the plan gives.
  const spec = automaticSelected
    ? sizeOf(offer.specs, planTier(offer, quota))
    : withRoom(ownSpec && sizes && specInRange(sizes, ownSpec) ? ownSpec : sizeOf(offer.specs, tier), sizes, needsGib);
  // The dials' size where no name is it, sent in numbers.
  const ownSize = spec && !tierOfSpec(offer, spec) ? spec : null;
  const staged = hosted !== null && !hostedMachine && !!spec;
  const automatic = followsPlan ? { checked: automaticSelected, onSelect: () => setSizeLeftToPlan(true) } : undefined;
  const pickSize = (size: ResourceTier) => {
    setPickedTier(size);
    setSizeLeftToPlan(false);
  };
  // The dials' pick, kept by name too where it has one: the numbers of a name
  // are each provider's own, so a named pick moves to another by its name.
  const pickSpec = (next: ComputerSize) => {
    setOwnSpec(next);
    pickSize(tierOfSpec(offer, next) ?? pickedTier);
  };
  const pickSource = (kind: string) => {
    if (ownSpec && tierOfSpec(offer, ownSpec)) setOwnSpec(null);
    setPicked(kind);
  };

  // For a user whose computers are held to totals, what this one comes to.
  const fitOf = (size: ComputerSize | null) => quota?.allowance && computerList && size && hosted !== null && !hostedMachine
    ? fitAllowance(quota.allowance, computerList.computers, size, moving?.replaced ? moving.computer : null) : null;
  // Left to the plan, it is made at Small and grows only where there is room.
  const planned = fitOf(spec);
  const fit = automaticSelected && planned?.block ? fitOf(sizeOf(offer.specs, 'standard')) : planned;
  const stop = stopsFirst(fit);

  // A size the plan allows that this provider does not run but another open
  // one does (Extra Large, on E2B alone) is named with the way there, in
  // place of the upgrade line: a bigger plan is not what the user lacks.
  const elsewhere = hosted !== null ? tierElsewhere(providers, hosted, offer.tiers, quota, gate) : null;
  const capLocked = atCap && providers.some((p) => providerCountsTowardCap(p.kind));
  // A plan's lock, which upgrading opens; a rule's is not.
  const providerLocked = choosesProvider
    && providers.some((p) => providerLock(p, { ...gate, atCap: false }) === 'not_on_plan');
  const tierLocked = !own && !elsewhere && offer.tiers.some((id) => needsBiggerPlan(quota, id));
  // The cap is the lock in the way of the most, so it is the one named.
  const upgradeLead = capLocked
    ? t('computers:computer.capPlanLimited', 'Need more computers than your plan includes?')
    : providerLocked && tierLocked
      ? t('computers:computer.planLimitedBoth', "Need a provider or spec your plan doesn't include?")
      : providerLocked
        ? t('computers:computer.planLimitedProvider', "Need a provider your plan doesn't include?")
        : tierLocked || (fit?.block && !stop && quota?.allowance?.can_grow)
          ? t('computers:computer.spec.planLimited', 'Need a bigger spec than your plan includes?')
          : null;
  // The body the form would send, or null while it cannot send one. A machine
  // the user brings, this Mac included, sends its setup's part and always names
  // its kind, since the server takes a target only with it. Only a name the
  // user typed is sent: the one the field suggests the server gives anyway,
  // numbering past a computer that took it meanwhile, where a name sent is
  // refused when one of them has it. The size is sent unless the user left it
  // to the plan: a size sent is the owner's and stays put.
  const trimmedName = (typed ?? '').trim();
  const fields: ComputerCreate | null = source === 'thisMac'
    ? addThisMac.body({ name: trimmedName })
    : pairs
      ? ssh.create && ownMachineCreate(ssh.create, { name: trimmedName })
      : {
        ...(trimmedName || moving ? { name: trimmedName || name } : {}),
        // Sent rather than left to the server's same default: a size sent
        // marks the computer as sized by its owner (`sized_by_owner`).
        ...(hostedMachine ? { resource_tier: 'standard' } : automaticSelected ? {} : ownSize ? { spec: ownSize } : { resource_tier: (spec && tierOfSpec(offer, spec)) ?? tier }),
        ...((choosesProvider || moving) && hosted ? { kind: hosted } : {}),
      };
  // Every provider on offer locked leaves nothing to create on. The cap locks
  // even a lone provider, which the form shows no choice for.
  const blocked = ((choosesProvider || atCap || moving) && !own && hosted === null) || !fields
    || (staged && !automaticSelected && sizeBlockReason(offer, quota, spec) !== null)
    || (needsGib !== null && !!spec && spec.disk_gib < needsGib)
    || (!!fit?.block && !stop);
  // The same body taking over the folder a computer of another account holds.
  const takeOverBody = takeOver && fields?.ssh ? { ...fields, ssh: { ...fields.ssh, take_over: takeOver } } : null;

  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (busy || blocked) return;
    // A name already taken would only be refused once the other had stopped.
    const holder = (stop || moving) && trimmedName
      ? computerList?.computers.find((c) => c.computer_id !== moving?.computer.computer_id && sameComputerName(c.name, trimmedName)) : null;
    if (holder) {
      setNameHeldBy(holder.name);
      return;
    }
    onSubmit(fields, stop);
  };

  const sizeRefusal = staged && !busy ? nameError ?? error : null;
  const footer = (
    <div className="flex flex-wrap items-center justify-end gap-2">
      {sizeRefusal && <SizeRefusal id={refusalId}>{sizeRefusal}</SizeRefusal>}
      {/* Beside the buttons, so a plan's limits never push the form past its panel. */}
      {upgradeLead && !sizeRefusal && (
        <div className="me-auto max-sm:basis-full">
          <PlanUpgradeHint lead={upgradeLead} testId="create-computer-plan-cta" />
        </div>
      )}
      <Button type="button" variant="ghost" onClick={onClose} disabled={busy}>
        {moving ? t('common.back', 'Back') : t('common.cancel')}
      </Button>
      {/* Where this Mac's setup waits on the user (the disclosure, an approval,
          a retry), the button is its next step rather than Add computer. */}
      {source === 'thisMac' && mac.action ? (
        <RemoteControlActionButton state={mac} busy={busy} />
      ) : (
        <Button type="submit" form={formId} disabled={busy || blocked} aria-busy={busy} data-computer-power={stop ? '' : undefined}>
          {own
            ? (busy ? t('computer.adding', 'Adding...') : t('computer.add', 'Add computer'))
            : moving ? (stop ? t('computers:computer.move.stopAndContinue', { name: shortName(stop.name) }) : t('computers:computer.move.continue'))
            : busy ? t('computers:computer.creating', 'Creating...')
              : stop ? t('computers:computer.allowance.stopAndCreate', 'Stop {{name}} and create', { name: shortName(stop.name) })
                : t('computer.create', 'Create computer')}
        </Button>
      )}
    </div>
  );

  // The hosted sandboxes come first, then the user's own machines: This Mac,
  // then SSH, both in preview.
  const providerCards = providerOptions(t, providers, gate).map((o) =>
    // Beside the title, where a lock note would sit; a lock note wins.
    o.value === 'ssh' && !o.note ? {
      ...o,
      ...(serverTakesWindows(providerData) ? { description: t('computers:computer.ssh.anyMachine') } : {}),
      note: t('computer.ssh.previewLabel', 'Preview'),
    } : o,
  );
  const options: RadioCardOption<string>[] = [
    ...providerCards.filter((o) => providerManagesSpec(o.value)),
    ...(thisMacCard ? [thisMacOption(t, thisMacCard, gate)] : []),
    ...(pcCommandCard ? [thisPcOption(t, gate)] : []),
    ...providerCards.filter((o) => !providerManagesSpec(o.value)),
  ];

  return (
    <ModalShell
      labelId={titleId}
      title={moving?.title ?? t('computer.newComputer', 'New computer')}
      subtitle={own || isMobile || moving ? undefined : t(
        'computer.createDesc',
        'A separate machine with its own files. Workspaces you put on it start and stop with it.',
      )}
      onClose={onClose}
      closeDisabled={busy}
      // One width whatever is picked, so the row of providers holds still under the pointer.
      width="table"
      density="form"
      // Every provider shows the same name field and cards over a body of its
      // own, so a pick changes only that body: the panel holds its size and a
      // longer body (this Mac's disclosure) scrolls. Sized for the spec list.
      // A machine reached by a command has neither field nor picture yet, and
      // would leave that size half empty, so it takes its own.
      fixedHeight={options.length > 1 && !pairs && !staged ? FORM_HEIGHT : undefined}
      stacked
      anchor={moving ? 'top' : undefined}
      footer={footer}
    >
      <form id={formId} onSubmit={submit} className="spec-form" data-refused={sizeRefusal ? '' : undefined}>
        {options.length > 1 && !(pairs && ssh.ready) && (
          <RadioCardGroup
            options={options}
            value={source === 'thisMac' ? THIS_MAC_OPTION : source === 'pcByCommand' ? THIS_PC_OPTION : source === 'ssh' ? 'ssh' : hosted}
            onChange={pickSource}
            label={t('computer.provider.label', 'Provider')}
            layout="tiles"
          />
        )}

        {thisMacCard === 'needsApp' && source !== 'ssh' && (
          <p className="-mt-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }} data-testid="this-mac-needs-app">
            <Trans
              t={t}
              i18nKey="computer.remoteControl.needsAppHint"
              defaults="To add this Mac, <download>get the desktop app</download> and open this form there."
              components={{ download: <DesktopDownloadLink /> }}
            />
          </p>
        )}

        {/* Each Mac pairs itself, from the app running on it. */}
        {thisMacCard === 'added' && source !== 'ssh' && (
          <p className="-mt-2 text-xs" style={{ color: 'var(--color-text-tertiary)' }} data-testid="this-mac-another">
            <Trans
              t={t}
              i18nKey="computers:computer.remoteControl.anotherMacHint"
              defaults="To add another Mac, <download>get the desktop app</download> on it and open this form there."
              components={{ download: <DesktopDownloadLink /> }}
            />
          </p>
        )}

        <div className={staged ? 'spec-form-grid' : undefined} inert={staged && busy}>
        {staged && (
          <MachineStage brand={providerLabel(hosted ?? '', t)} name={specName(t, offer, spec)} spec={spec} part={part}
            foot={<CreditsPerHour cost={quota?.running_cost} kind={hosted} spec={spec} />} />
        )}
        <div className="spec-form-side">
        {!reaching && !staged && (
          <MachinePreview
            machine={
              own
                ? ownPreview(t, own.ready, source === 'thisMac' ? (appOnPc() ? 'windows' : 'macbook') : null)
                : hostedMachine
                  ? localPreview(t, hosted, clientOs())
                  : hostedPreview(t, hosted ?? providers[0]?.kind ?? null, offer, tier)
            }
          />
        )}
        {!reaching && (
          <div className="flex flex-col gap-1.5">
            <label htmlFor={nameId} className="text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>
              {t('computer.nameLabel', 'Name')}
              {/* A field holding a name is not one to leave blank. */}
              {suggested === null && (
                <>
                  {' '}
                  <span className="font-normal" style={{ color: 'var(--color-text-tertiary)' }}>{t('common.optional')}</span>
                </>
              )}
            </label>
            <NameRefusal refusal={nameError} saidIn={staged ? refusalId : undefined} edge="var(--color-shell-edge, var(--color-border-muted))">
              {(field, borderColor) => (
                <Input
                  ref={nameRef}
                  id={nameId}
                  value={name}
                  maxLength={COMPUTER_NAME_MAX}
                  onChange={(e) => {
                    setTyped(e.target.value);
                    setNameHeldBy(null);
                    onNameEdit?.();
                  }}
                  // The suggested name is replaced by typing, as a rename field's is;
                  // the click that focused it would otherwise drop a caret into it.
                  onFocus={(e) => {
                    if (typed === null) e.currentTarget.select();
                  }}
                  onMouseUp={(e) => {
                    if (typed === null) e.preventDefault();
                  }}
                  disabled={busy}
                  autoComplete="off"
                  spellCheck={false}
                  {...field}
                  // Cleared, it still says what the computer will be called; a machine
                  // the user brings says so before it has answered with its name.
                  placeholder={suggested ?? (own ? t('computers:computer.nameFromMachine', "Defaults to the machine's name") : undefined)}
                  style={{ backgroundColor: 'var(--color-shell-fill, var(--color-bg-input))', borderColor, color: 'var(--color-text-primary)' }}
                />
              )}
            </NameRefusal>
          </div>
        )}

        {source === 'thisMac' ? (
          <RemoteControlSetup
            state={mac}
            account={thisMac.status?.account ?? ''}
            linux={thisMac.status?.supported ? thisMac.status.linux : undefined}
            busy={busy}
          />
        ) : pairs ? (
          <SshSetup key={source} state={ssh} busy={busy} only={source === 'pcByCommand' ? 'windows' : undefined} />
        ) : hostedMachine ? null : staged && sizes ? (
          <SpecPicker
            offer={offer}
            sizes={sizes}
            value={spec}
            onChange={pickSpec}
            quota={quota}
            automatic={automatic}
            onPart={setPart}
            usedGib={needsGib}
            usedNote={typeof moving?.needsBytes === 'number' ? t('computers:computer.move.needs', { size: neededBytes(moving.needsBytes, locale) }) : undefined}
          />
        ) : (
          // Before the list answers whether the size may be left to the plan,
          // a click on the size shown is a pick too, though the radio already
          // checked changes nothing: the answer must not take it back.
          <div className="contents" onClickCapture={computerList ? undefined : () => setSizeLeftToPlan(false)}>
            <TierRadioGroup
              offer={offer}
              value={tier}
              onChange={pickSize}
              label={t('computer.tierLabel', 'Computer spec')}
              quota={quota}
              automatic={automatic}
              tooSmall={(id) => !holds(id)}
            />
          </div>
        )}

        {fit && <AllowanceMeter fit={fit} />}

        {elsewhere && (
          <p className="text-xs" data-testid="create-computer-tier-elsewhere" style={{ color: 'var(--color-text-secondary)' }}>
            {t('computers:computer.tierElsewhere', '{{tier}} is available on {{provider}}.', {
              tier: tierLabel(t, elsewhere.tier),
              provider: providerLabel(elsewhere.kind, t),
            })}{' '}
            <button
              type="button"
              className="underline font-medium"
              style={{ color: 'var(--color-text-primary)' }}
              disabled={busy}
              onClick={() => {
                setPicked(elsewhere.kind);
                setOwnSpec(null);
                pickSize(elsewhere.tier);
              }}
            >
              {t('computers:computer.switchProvider', 'Switch to {{provider}}', { provider: providerLabel(elsewhere.kind, t) })}
            </button>
          </p>
        )}

        {error && !busy && !staged && (
          <CreateRefusal
            ref={errorRef}
            message={error}
            onTakeOver={takeOverBody ? () => onSubmit(takeOverBody, null) : undefined}
          />
        )}
        </div>
        </div>
      </form>
    </ModalShell>
  );
}

/** `size` with the smallest disk on offer that holds `gib`. */
function withRoom(size: ComputerSize | null, sizes: ComputerProviderOption['sizes'], gib: number | null): ComputerSize | null {
  if (!size || !sizes || gib === null || size.disk_gib >= gib) return size;
  return { ...size, disk_gib: sizes.disk_gib.find((n) => n >= gib) ?? size.disk_gib };
}

/**
 * The biggest size the plan has a slot of that `kind` does not run, and the
 * first other open provider that does. A size it lacks or has spent is no
 * reason to switch.
 */
function tierElsewhere(
  providers: readonly ComputerProviderOption[],
  kind: string,
  offered: readonly ResourceTier[],
  quota: WorkspaceQuota | null | undefined,
  gate: ProviderGate,
): { tier: ResourceTier; kind: string } | null {
  if (!isPlatformMode) return null;
  for (const tier of [...TIER_ORDER].reverse()) {
    const capacity = tierCapacity(quota, tier);
    if (!capacity || isTierBlocked(capacity) || offered.includes(tier)) continue;
    const other = providers.find(
      (p) =>
        p.kind !== kind &&
        providerManagesSpec(p.kind) &&
        !isProviderLocked(p, gate) &&
        offeredTiers(p).tiers.includes(tier),
    );
    if (other) return { tier, kind: other.kind };
  }
  return null;
}

export default CreateComputerDialog;
