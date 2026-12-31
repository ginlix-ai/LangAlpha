/**
 * The resource-tier vocabulary. Two surfaces choose a tier (changing a
 * computer's spec, and creating one), and a tier means the same thing in
 * both, so the ladder and the copy live here rather than once per dialog;
 * the picker itself is `tierRadioGroup.tsx`. The badge and the machine art
 * read these helpers on first paint, which the picker's radio cards need not
 * join.
 */
import type { useTranslation } from 'react-i18next';

import { isPlatformMode } from '@/config/hostMode';
import type {
  ComputerProviderOption,
  ComputerSize,
  ComputerSizeId,
  ComputerTierSpec,
  CustomSizeId,
  ResourceTier,
  WorkspaceCapacity,
  WorkspaceQuota,
} from '@/types/api';

export type Translate = ReturnType<typeof useTranslation>['t'];

/** Every tier, smallest first. */
export const TIER_ORDER: ResourceTier[] = ['standard', 'performance', 'max', 'xlarge'];

/**
 * What a picker offers when the provider's own list is unknown: still
 * loading, an older server, or a computer on a provider no longer offered.
 * The sizes every hosted provider runs, so xlarge is not one.
 */
const BASE_TIERS: readonly ResourceTier[] = ['standard', 'performance', 'max'];

/** The tier a value names, or null for a missing or unknown one. */
export function knownTier(tier: unknown): ResourceTier | null {
  return TIER_ORDER.find((id) => id === tier) ?? null;
}

/** The numbers a custom size's id spells out, or null for anything else. */
export function customSize(tier: unknown): ComputerSize | null {
  const found = typeof tier === 'string' ? /^c(\d+)-m(\d+)-d(\d+)$/.exec(tier) : null;
  return found && { cpu: Number(found[1]), memory_gib: Number(found[2]), disk_gib: Number(found[3]) };
}

/** Coerce an unknown/legacy value to a size this build can show (defaults to standard). */
export function normalizeTier(tier: unknown): ComputerSizeId {
  return knownTier(tier) ?? (customSize(tier) ? (tier as CustomSizeId) : 'standard');
}

/** Localized display name for a size: its name, or the numbers of the user's own. */
export function tierLabel(t: Translate, tier: ComputerSizeId): string {
  const own = customSize(tier);
  return own ? sizeFacts(t, own).join(' · ') : t(`workspace.tier.${tier as ResourceTier}`);
}

/** A size in three short numbers, for a line that says what it is of. */
export function sizeFacts(t: Translate, size: ComputerSize): string[] {
  return [
    t('workspace.tierFact.cpu', '{{count}} vCPU', { count: size.cpu }),
    t('workspace.tierFact.gb', '{{count}} GB', { count: size.memory_gib }),
    t('workspace.tierFact.gb', '{{count}} GB', { count: size.disk_gib }),
  ];
}

/** The numbers of `tier` on a provider, alone; null while its named sizes are unknown. */
export function sizeOf(specs: readonly ComputerTierSpec[], tier: ComputerSizeId): ComputerSize | null {
  const named = specs.find((s) => s.tier === tier);
  return customSize(tier) ?? (named ? { cpu: named.cpu, memory_gib: named.memory_gib, disk_gib: named.disk_gib } : null);
}

/** Whether `other` fits in `size`. */
export function sizeHolds(size: ComputerSize, other: ComputerSize): boolean {
  return size.cpu >= other.cpu && size.memory_gib >= other.memory_gib && size.disk_gib >= other.disk_gib;
}

/**
 * Whether the named size `tier` is a step up from `from`. Two names compare by
 * their order; from a size of the user's own, only one it fits in is.
 */
export function isLargerTier(specs: readonly ComputerTierSpec[], tier: ResourceTier, from: ComputerSizeId): boolean {
  const own = customSize(from);
  if (!own) return TIER_ORDER.indexOf(tier) > TIER_ORDER.indexOf(from as ResourceTier);
  const size = sizeOf(specs, tier);
  return !!size && sizeHolds(size, own);
}

/** The sizes a picker shows, and what each one is when the server said. */
export interface TierOffer {
  tiers: ResourceTier[];
  /** Empty when unknown, and a card then shows its name alone. */
  specs: readonly ComputerTierSpec[];
}

/**
 * The tiers `provider` offers, smallest first, with `current` kept in so the
 * tier a computer is on always renders. Unknown falls back to the base ladder.
 */
export function offeredTiers(
  provider: ComputerProviderOption | null | undefined,
  current: ComputerSizeId | null = null,
): TierOffer {
  const specs = provider?.tiers;
  return {
    tiers: TIER_ORDER.filter((id) =>
      id === current || (specs ? specs.some((s) => s.tier === id) : BASE_TIERS.includes(id))),
    specs: specs ?? [],
  };
}

/** A tier's count quota. Only elevated tiers carry one, and only in platform mode. */
export function tierCapacity(
  quota: WorkspaceQuota | null | undefined,
  tier: ResourceTier,
): WorkspaceCapacity | null {
  if (tier === 'performance') return quota?.performance ?? null;
  if (tier === 'max') return quota?.max ?? null;
  if (tier === 'xlarge') return quota?.xlarge ?? null;
  return null;
}

/**
 * The quota as a spec change on a computer counted as `current` reads it. A plan has
 * one slot for a computer bigger than Small, open at any size up to its
 * largest, and every larger size counts the computers held in it. A computer
 * already there gives its slot up as it moves, so each limited size reads one
 * fewer used, as the server's gate counts it. A size the plan leaves out
 * stays out.
 */
export function quotaForSpecChange(
  quota: WorkspaceQuota | null | undefined,
  current: ResourceTier,
): WorkspaceQuota | null | undefined {
  if (!quota || current === 'standard') return quota;
  const returned = (capacity: WorkspaceCapacity | null) =>
    capacity && capacity.limit > 0 ? { ...capacity, used: Math.max(0, capacity.used - 1) } : capacity;
  return {
    ...quota,
    performance: returned(quota.performance),
    max: returned(quota.max),
    xlarge: quota.xlarge && returned(quota.xlarge),
  };
}

/**
 * Why a tier cannot be picked: the plan excludes it, or its quota is spent.
 * Null when it can. A negative limit is unlimited.
 */
export function tierBlockReason(capacity: WorkspaceCapacity | null | undefined): 'not_on_plan' | 'used_up' | null {
  if (!isPlatformMode || !capacity) return null;
  if (capacity.limit === 0) return 'not_on_plan';
  return capacity.limit > 0 && capacity.used >= capacity.limit ? 'used_up' : null;
}

/**
 * The named size a plan counts `tier` as, as the server's gate has it. A plan
 * opens sizes by name, so one of the user's own counts as the smallest with
 * its CPU and memory, or the largest where none has them. Disk opens nothing:
 * it is paid for where the provider charges for it.
 */
export function countedTier(offer: TierOffer, tier: ComputerSizeId): ResourceTier {
  const own = customSize(tier);
  return own ? countedSize(offer, own) : (tier as ResourceTier);
}

function countedSize(offer: TierOffer, size: ComputerSize): ResourceTier {
  return offer.tiers.find((id) => {
    const named = sizeOf(offer.specs, id);
    return named && named.cpu >= size.cpu && named.memory_gib >= size.memory_gib;
  }) ?? offer.tiers.at(-1) ?? 'standard';
}

/** Why the plan keeps a size closed, or null when it is open. */
export function sizeBlockReason(offer: TierOffer, quota: WorkspaceQuota | null | undefined, size: ComputerSize) {
  return tierBlockReason(tierCapacity(quota, countedSize(offer, size)));
}

export function isTierBlocked(capacity: WorkspaceCapacity | null | undefined): boolean {
  return tierBlockReason(capacity) !== null;
}

/**
 * Whether only a bigger plan opens `tier`: the plan leaves it out and every
 * size above it too. A plan opens every size up to its largest, so a size it
 * leaves out sits above that, and a Max plan is never told to upgrade.
 */
export function needsBiggerPlan(quota: WorkspaceQuota | null | undefined, tier: ResourceTier): boolean {
  if (tierBlockReason(tierCapacity(quota, tier)) !== 'not_on_plan') return false;
  return TIER_ORDER.slice(TIER_ORDER.indexOf(tier)).every((id) => (tierCapacity(quota, id)?.limit ?? 0) === 0);
}

/**
 * The plan's one slot for computers bigger than Small, which every larger
 * size counts against: what each of them reports, as one count. Null where
 * there is nothing to say of it: an unknown quota, an unlimited plan, or a
 * plan with no larger size at all.
 */
export function largerSlot(quota: WorkspaceQuota | null | undefined): WorkspaceCapacity | null {
  const capacities = TIER_ORDER.slice(1)
    .map((id) => tierCapacity(quota, id))
    .filter((c): c is WorkspaceCapacity => !!c);
  if (capacities.some((c) => c.limit < 0)) return null;
  const limited = capacities.filter((c) => c.limit > 0);
  if (!limited.length) return null;
  return {
    used: Math.max(...limited.map((c) => c.used)),
    limit: Math.max(...limited.map((c) => c.limit)),
  };
}

/**
 * vCPU, RAM and disk, from the provider's config rather than the catalogs,
 * so the row says what the machine will be. None while that is unknown:
 * a name with no numbers beats numbers that may be wrong.
 */
export function tierFacts(t: Translate, spec: ComputerSize | null | undefined): string[] | undefined {
  if (!spec) return undefined;
  return [
    t('workspace.tierFact.cpu', '{{count}} vCPU', { count: spec.cpu }),
    t('workspace.tierFact.memory', '{{count}} GB RAM', { count: spec.memory_gib }),
    t('workspace.tierFact.disk', '{{count}} GB disk', { count: spec.disk_gib }),
  ];
}
