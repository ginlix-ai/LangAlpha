import type { useTranslation } from 'react-i18next';

import type { ClientOs } from '@/lib/clientOs';
import type { Computer, ComputerSize, ComputerSizeId, ResourceTier } from '@/types/api';

import { isComputerStatusTransitional } from '../../utils/computerStatus';
import { providerLabel } from '../providerUi';
import { effectiveSize, effectiveTier } from '../specChangeUi';
import { knownTier, sizeOf, tierFacts, tierLabel, type TierOffer } from '../tierUi';
import type { SshReady } from '../sshTarget';

type Translate = ReturnType<typeof useTranslation>['t'];

export type MachineArtKind = 'macbook' | 'macStudio' | 'macMini' | 'imac' | 'windows' | 'linux' | 'cloud';
/** `prep` is getting ready (made, prepared or starting), `stopping` on its way down. */
export type MachineState = 'on' | 'off' | 'prep' | 'stopping';

/**
 * Which drawing a computer gets. A hosted computer is a box on a desk, sized
 * by its spec. One the user brings is drawn as what its probe found.
 */
export function machineArtOf(computer: Pick<Computer, 'kind' | 'ssh' | 'config'>): MachineArtKind {
  if (computer.kind === 'local') return ownMachineArt(localMachine(computer));
  if (computer.kind !== 'ssh') return 'cloud';
  const ssh = computer.ssh;
  return ownMachineArt(ssh ?? {});
}

/** What the machine the server runs on said of itself as it last started. */
export interface LocalMachineFacts {
  model?: string | null;
  os?: string | null;
  distro?: string | null;
  arch?: string | null;
  cpu?: string | null;
  cores?: number | null;
  memory_bytes?: number | null;
}

/**
 * A `local` computer has no SSH target to carry these, so they are read from
 * the row's `config`, where the start keeps them. Its system is told by its
 * name: only a Mac's says macOS.
 */
export function localMachine(computer: Pick<Computer, 'config'>): LocalMachineFacts {
  const config = computer.config ?? {};
  const facts = (config.machine ?? {}) as LocalMachineFacts;
  return {
    ...facts,
    model: typeof config.model === 'string' ? config.model : null,
    os: facts.distro?.startsWith('macOS') ? 'Darwin' : null,
  };
}

/** Whether a drawing is of a Mac, for the words that call a machine one. */
export function isMacArt(art: MachineArtKind): boolean {
  return art === 'macbook' || art === 'macStudio' || art === 'macMini' || art === 'imac';
}

/**
 * A machine the user brings: a Mac by the model name System Information
 * gives, a Windows PC as a laptop, a Linux machine as a desk. A Mac whose model was never read (added
 * before the probe asked) is
 * drawn as a MacBook, the Mac most people bring.
 */
export function ownMachineArt({ model, os, ...system }: MachineSystem & { model?: string | null; os?: string | null }): MachineArtKind {
  const name = model ?? '';
  if (name.startsWith('MacBook')) return 'macbook';
  if (name.startsWith('Mac Studio') || name.startsWith('Mac Pro')) return 'macStudio';
  if (name.startsWith('Mac mini')) return 'macMini';
  if (name.startsWith('iMac')) return 'imac';
  if (os === 'Darwin' || name) return 'macbook';
  if (isWindows(system)) return 'windows';
  return 'linux';
}

interface MachineSystem {
  distro?: string | null;
  health?: { detail?: { wsl?: boolean | null } | null } | null;
}

/**
 * A Windows PC, whose Linux environment is what the server reaches. One added
 * before its probe named Windows is told by its helper, which says it is in WSL.
 */
export function isWindows(machine: MachineSystem | null | undefined): boolean {
  return !!machine?.distro?.startsWith('Windows') || !!machine?.health?.detail?.wsl;
}

/**
 * What a machine the user brings is called by what its probe read: its model,
 * else "Mac", "Windows" or "Linux", else null for the caller's own fallback.
 */
export function ownMachineModel({ model, os, ...system }: MachineSystem & { model?: string | null; os?: string | null }): string | null {
  if (model) return model;
  if (os === 'Darwin') return 'Mac';
  if (isWindows(system)) return 'Windows';
  return os === 'Linux' ? 'Linux' : null;
}

/** The model as the card names it, for a machine the user brings. */
export function machineModelOf(computer: Pick<Computer, 'kind' | 'ssh' | 'config'>): string | null {
  if (computer.kind === 'local') return ownMachineModel(localMachine(computer));
  if (computer.kind !== 'ssh') return null;
  const ssh = computer.ssh;
  return ownMachineModel(ssh ?? {});
}

/** What the drawing shows: the machine's light follows its status line. */
export function machineStateOf(computer: Pick<Computer, 'status'>, preparing: boolean): MachineState {
  if (preparing) return 'prep';
  if (computer.status === 'running') return 'on';
  if (computer.status === 'stopping') return 'stopping';
  return isComputerStatusTransitional(computer.status) ? 'prep' : 'off';
}

/** The size a hosted machine is drawn at: its numbers, else the name that stands in for them. */
export function hostedSize(computer: Pick<Computer, 'spec' | 'resource_tier' | 'spec_change'>): { spec: ComputerSize | null; tier?: ResourceTier } {
  return { spec: effectiveSize(computer), tier: knownTier(effectiveTier(computer)) ?? undefined };
}

/** What a form's preview draws: the machine, null for the dashed ghost, and its corners. */
export interface PreviewMachine {
  art: MachineArtKind | null;
  name: string;
  detail: string;
  brand: string;
  tier?: ComputerSizeId;
  spec?: ComputerSize | null;
}

/**
 * A hosted machine, its box sized by the spec, with the spec in the corner:
 * its numbers where the provider gave them, else its name.
 */
export function hostedPreview(t: Translate, kind: string | null, offer: TierOffer, tier: ComputerSizeId): PreviewMachine {
  const brand = kind ? providerLabel(kind, t) : '';
  const size = sizeOf(offer.specs, tier);
  return {
    art: 'cloud', name: brand, detail: tierFacts(t, size)?.join(' · ') ?? tierLabel(t, tier), brand, tier,
    spec: size,
  };
}

/**
 * The machine the server runs on, which the browser is on too, so what it is
 * is known before anything has run there.
 */
export function localPreview(t: Translate, kind: string, os: ClientOs): PreviewMachine {
  return { art: os === 'mac' ? 'macbook' : os === 'windows' ? 'windows' : 'linux', name: providerLabel(kind, t), detail: '', brand: '' };
}

/**
 * A machine the user brings, drawn once it has been reached and its model
 * read. The one the app runs on is known from the start; any other is the ghost until then.
 */
export function ownPreview(t: Translate, ready: SshReady | null, thisMachine: MachineArtKind | null): PreviewMachine {
  const ownMachine = t('computer.card.ownMachine', 'Own machine');
  if (ready) {
    return { art: ownMachineArt(ready.probe), name: ownMachineModel(ready.probe) ?? ownMachine, detail: ready.probe.hostname, brand: '' };
  }
  if (thisMachine) return { art: thisMachine, name: t('computer.remoteControl.thisMacBadge', 'This Mac'), detail: '', brand: '' };
  return { art: null, name: ownMachine, detail: t('computer.card.previewPending', "Drawn once it's reached"), brand: '' };
}
