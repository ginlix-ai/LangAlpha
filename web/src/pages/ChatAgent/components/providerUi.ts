/**
 * The provider vocabulary: what each sandbox backend is called, how it is
 * described, and whether it is a machine the user brings. One table, read by
 * the create form and by the computer rows, so a provider is described the
 * same way everywhere.
 */
import type { useTranslation } from 'react-i18next';

import { isPlatformMode } from '@/config/hostMode';
import { DESKTOP_DOWNLOAD_URL } from '@/config/supportLinks';
import type { Computer, ComputerProviderOption, WorkspaceQuota } from '@/types/api';

import { underRemoteControl } from '../utils/underRemoteControl';
import type { RadioCardOption } from './radioCardGroup';

type Translate = ReturnType<typeof useTranslation>['t'];

interface ProviderUi {
  /** Labels are product names and read the same in every language; a phrase has a key instead. */
  label?: string;
  labelKey?: string;
  descKey: string;
  /** The user's own machine, which they size, power and keep. */
  ownMachine?: true;
  /** We log in with a key its `authorized_keys` holds. */
  loginKey?: true;
  /** The server writes its status from the connection, so the app never
   *  starts or stops it and words its status as connected or not. */
  connects?: true;
}

const PROVIDER_UI: Partial<Record<string, ProviderUi>> = {
  daytona: { label: 'Daytona', descKey: 'computer.provider.daytonaDesc' },
  daytona_v2: { label: 'Daytona', descKey: 'computer.provider.microVmDesc' },
  e2b: { label: 'E2B', descKey: 'computer.provider.microVmDesc' },
  docker: { label: 'Docker', descKey: 'computer.provider.dockerDesc' },
  ssh: {
    labelKey: 'computer.provider.sshLabel', descKey: 'computer.provider.sshDesc', ownMachine: true, loginKey: true, connects: true,
  },
  local: { labelKey: 'computer.provider.localLabel', descKey: 'computer.provider.localDesc', ownMachine: true },
};

/**
 * A machine the user brings is sized, powered and kept by them, so the app
 * offers no tier, spec change or always-on for it.
 */
export function providerManagesSpec(kind: string): boolean {
  return !providerIsOwnMachine(kind);
}

/**
 * A machine the user brings. Any computer may be primary, this one included,
 * but Home on it needs a cloud computer to stand in while it can't be reached,
 * so making it primary says so. A primary the user brings can be removed,
 * Home moving to another computer first; a hosted primary is kept, so
 * nothing is offered on it.
 */
export function providerIsOwnMachine(kind: string): boolean {
  return !!providerUi(kind)?.ownMachine;
}

/** Whether a computer of this kind has a connection for a status; `statusIsConnection` reads it. */
export function providerConnects(kind: string): boolean {
  return !!providerUi(kind)?.connects;
}

/**
 * Whether a computer made on `kind` can take the move of one on `from`. A new
 * size on the same provider is Change spec's; another machine of the user's
 * own is another machine.
 */
export function takesMoveFrom(kind: string, from: string): boolean {
  return providerManagesSpec(kind) ? kind !== from : providerConnects(kind);
}

/** What New computer adds: a machine reached over SSH only where one is on offer. */
export function newComputerNote(t: Translate, providers: readonly ComputerProviderOption[] | undefined): string {
  return providers?.some((p) => providerUi(p.kind)?.loginKey)
    ? t('computer.card.newOwn', 'A cloud computer, or a machine you already have, reached over SSH.')
    : t('computer.card.newCloud', 'Another cloud computer, for work you want kept on its own machine.');
}

/**
 * Removing a machine the user brings stops using it and leaves their files
 * there, and deleting a workspace on one leaves its folder unless the user
 * asks for it to go; on every other provider the disk goes with the computer.
 */
export function providerKeepsFilesOnRemove(kind: string): boolean {
  return providerIsOwnMachine(kind);
}

/**
 * Our key sits in the machine's `authorized_keys` for as long as we log in
 * there, so removing the computer can take it out; a sandbox has no such line.
 */
export function providerHoldsOurKey(kind: string): boolean {
  return !!providerUi(kind)?.loginKey;
}

// hasOwn: a wire value like 'constructor' must not resolve to a prototype member.
function providerUi(kind: string) {
  return Object.hasOwn(PROVIDER_UI, kind) ? PROVIDER_UI[kind] : undefined;
}

/** A kind this build does not know is shown as the server spells it. */
export function providerLabel(kind: string, t: Translate): string {
  const ui = providerUi(kind);
  return ui?.labelKey ? t(ui.labelKey) : (ui?.label ?? kind);
}

/**
 * What a machine runs on, as a list of computers names it: this Mac, a Mac
 * under remote control, or its provider. A helper is an `ssh` computer only
 * underneath, so it is not called one.
 */
export function computerSourceLabel(
  t: Translate,
  computer: Pick<Computer, 'kind' | 'ssh'>,
  thisMac: boolean,
): string {
  if (thisMac) return t('computer.remoteControl.thisMacBadge', 'This Mac');
  if (underRemoteControl(computer.ssh)) return t('computer.remoteControl.provider', 'Remote control');
  return providerLabel(computer.kind, t);
}

export function providerDescription(kind: string, t: Translate): string {
  const ui = providerUi(kind);
  return ui ? t(ui.descKey) : '';
}

/**
 * Whether a computer on this provider counts toward the plan's computer cap.
 * A machine the user brings is theirs to keep, so it never does.
 */
export function providerCountsTowardCap(kind: string): boolean {
  return !providerUi(kind)?.ownMachine;
}

/** Whether the user holds as many counted computers as the plan allows. Unknown never is. */
export function computerCapReached(quota: WorkspaceQuota | null | undefined): boolean {
  const cap = quota?.computers;
  return isPlatformMode && !!cap && cap.limit >= 0 && cap.used >= cap.limit;
}

/**
 * What locks providers for a new computer beyond the plan: the plan's
 * computer cap reached, and a rule against machines the user brings, as the
 * sentence that says it (null when there is none).
 */
export interface ProviderGate {
  atCap: boolean;
  ownMachinesRule: string | null;
}

/**
 * Why a new computer cannot go on this provider, or null when it can: a rule
 * against machines the user brings, the plan lacks the provider, or the cap
 * is reached and the provider's computers count toward it.
 */
export function providerLock(provider: ComputerProviderOption, gate: ProviderGate): 'not_on_plan' | 'at_cap' | 'rule' | null {
  // A rule against machines the user brings outranks the plan: nothing about
  // the plan would open it.
  if (gate.ownMachinesRule !== null && providerIsOwnMachine(provider.kind)) return 'rule';
  if (provider.allowed === false) return 'not_on_plan';
  return gate.atCap && providerCountsTowardCap(provider.kind) ? 'at_cap' : null;
}

export function isProviderLocked(provider: ComputerProviderOption, gate: ProviderGate): boolean {
  return providerLock(provider, gate) !== null;
}

/** The deployment default when it is open, else the first one that is. */
export function defaultProviderKind(providers: readonly ComputerProviderOption[], gate: ProviderGate): string | null {
  const open = providers.filter((p) => !isProviderLocked(p, gate));
  return (open.find((p) => p.is_default) ?? open[0])?.kind ?? null;
}

/**
 * Whether the rows name each machine's provider: only when there is something
 * to tell apart, either a choice on offer or machines already on more than one.
 */
export function rowsShowProvider(
  providers: readonly ComputerProviderOption[] | undefined,
  computers: readonly Pick<Computer, 'kind'>[],
): boolean {
  return (providers?.length ?? 0) > 1 || new Set(computers.map((c) => c.kind)).size > 1;
}

/** The provider cards; a rule's lock takes its sentence as the description. */
export function providerOptions(t: Translate, providers: readonly ComputerProviderOption[], gate: ProviderGate): RadioCardOption<string>[] {
  return providers.map((p) => {
    const lock = providerLock(p, gate);
    return {
      value: p.kind,
      title: providerLabel(p.kind, t),
      description: lock === 'rule' && gate.ownMachinesRule !== null ? gate.ownMachinesRule : providerDescription(p.kind, t),
      note: lock === 'rule' ? t('organization.machines.notAllowed')
        : lock === 'not_on_plan'
        ? t('workspace.quotaNotOnPlan', 'Not on your plan')
        : lock === 'at_cap' ? t('computer.provider.capReached', 'Limit reached') : null,
      disabled: lock !== null,
    };
  });
}

/** The card of this PC in a browser, where it is added by its own command, as an `ssh` computer. The desktop app on it adds it as this Mac's card does. */
export const THIS_PC_OPTION = 'this-pc';

/** The card of the Mac or PC the desktop app runs on. Not a provider kind: it is added by remote control as an `ssh` computer. */
export const THIS_MAC_OPTION = 'this-mac';

/**
 * Whether this Mac can still be added, or a computer already is this Mac; or,
 * held, that it takes the desktop app, on a Mac in a browser (`needsApp`).
 */
export type ThisMacCard = 'offered' | 'added' | 'needsApp';

/** A card's line in a browser: where to get the app that adds this machine. Null for a product with no download page. */
function getAppLine(t: Translate): Pick<RadioCardOption<string>, 'link'> | null {
  return DESKTOP_DOWNLOAD_URL ? { link: { label: t('computer.remoteControl.getApp'), href: DESKTOP_DOWNLOAD_URL } } : null;
}

/** This Mac's or PC's card, after the hosted providers: offered in the desktop app, held in a browser on a Mac. */
export function thisMacOption(t: Translate, state: ThisMacCard, gate: ProviderGate, system: string | null): RadioCardOption<string> {
  const title = t('computer.remoteControl.thisMacBadge', 'This Mac');
  if (gate.ownMachinesRule !== null) {
    return {
      value: THIS_MAC_OPTION,
      title,
      description: gate.ownMachinesRule,
      note: t('organization.machines.notAllowed'),
      disabled: true,
    };
  }
  return {
    value: THIS_MAC_OPTION,
    title,
    ...(state !== 'needsApp'
      ? { description: system ?? undefined }
      : getAppLine(t) ?? { description: t('computer.remoteControl.needsApp', 'Needs the desktop app') }),
    note: state === 'added' ? t('computer.remoteControl.alreadyAdded', 'Already added') : null,
    disabled: state !== 'offered',
  };
}

/** This PC's card, in a browser on Windows, where this server can set one up, or in an app too old to. */
export function thisPcOption(t: Translate, gate: ProviderGate, system: string | null, inApp: boolean): RadioCardOption<string> {
  const held = gate.ownMachinesRule;
  return {
    value: THIS_PC_OPTION,
    title: t('computer.remoteControl.cardTitlePc', 'This PC'),
    ...(held !== null ? { description: held } : (!inApp && getAppLine(t)) || { description: system ?? undefined }),
    note: held === null ? null : t('organization.machines.notAllowed'),
    disabled: held !== null,
  };
}
