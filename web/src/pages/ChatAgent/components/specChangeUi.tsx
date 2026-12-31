/**
 * How a running spec change reads wherever the computer shows. The change
 * runs on the server after the request that asked for it has answered, so
 * every surface reads its progress from the row's `spec_change`, never from a
 * mutation still being pending.
 */
import { useTranslation } from 'react-i18next';

import { Loader } from '@/components/ui/loader';
import { cn } from '@/lib/utils';
import type { Computer, ComputerProviderOption, ComputerSize, ComputerSizeId, ComputerSpecChange, ComputerTierSpec, ResourceTier } from '@/types/api';

import { TIER_ORDER, customSize, knownTier, normalizeTier, sizeFacts, sizeOf, tierLabel } from './tierUi';

type Translate = ReturnType<typeof useTranslation>['t'];

/** The change still running on this computer, if any. */
export function activeSpecChange(
  computer: Pick<Computer, 'spec_change'> | null | undefined,
): ComputerSpecChange | null {
  const change = computer?.spec_change;
  return change?.state === 'in_progress' ? change : null;
}

/**
 * The tier to show. A change that died mid-way leaves the row's tier on its
 * target, and only the next spec change clears it. The machine may be at
 * either size by then: the old one if the change died before the teardown,
 * the new one if the recreate had finished. Showing the tier it came from
 * keeps retrying the target reachable, and that retry always runs, so it
 * settles the machine either way.
 */
export function effectiveTier(
  computer: Pick<Computer, 'resource_tier' | 'spec_change'> | null | undefined,
): ComputerSizeId {
  return normalizeTier(shownTierValue(computer));
}

/** As `effectiveTier`, but null where the row names no size this build knows. */
export function knownEffectiveTier(
  computer: Pick<Computer, 'resource_tier' | 'spec_change'> | null | undefined,
): ComputerSizeId | null {
  const value = shownTierValue(computer);
  return knownTier(value) || customSize(value) ? normalizeTier(value) : null;
}

function shownTierValue(computer: Pick<Computer, 'resource_tier' | 'spec_change'> | null | undefined): unknown {
  const change = computer?.spec_change;
  if (change?.state === 'failed' && change.error?.code === 'interrupted' && change.from_tier) {
    return change.from_tier;
  }
  return computer?.resource_tier;
}

/**
 * The numbers of the size to show, by the same rule: after an interrupted
 * change the row's own numbers are the target's too, so they come from the
 * size it left, read off `specs`. Null where nobody gave them.
 */
export function effectiveSize(
  computer: Pick<Computer, 'resource_tier' | 'spec_change' | 'spec'>,
  specs: readonly ComputerTierSpec[] = [],
): ComputerSize | null {
  const own = shownTierValue(computer) === computer.resource_tier ? computer.spec : null;
  return own ?? sizeOf(specs, effectiveTier(computer));
}

/** The size to show in words: its numbers, else its name. */
export function effectiveSizeLabel(t: Translate, computer: Pick<Computer, 'resource_tier' | 'spec_change' | 'spec'>): string {
  const size = effectiveSize(computer);
  return size ? sizeFacts(t, size).join(' · ') : tierLabel(t, effectiveTier(computer));
}

/** Whether `computer` is still smaller than `tier`, counting a change
 *  already running as the size it moves to. A size of the user's own is
 *  measured against what `provider` gives `tier`, by CPU and memory as the
 *  server measures it, and is not called smaller while that is unknown. */
export function smallerThan(
  computer: Pick<Computer, 'resource_tier' | 'spec_change'>,
  tier: ResourceTier,
  provider: ComputerProviderOption | null | undefined,
): boolean {
  const change = activeSpecChange(computer);
  const size = change ? normalizeTier(change.target_tier) : effectiveTier(computer);
  const own = customSize(size);
  if (!own) return TIER_ORDER.indexOf(size as ResourceTier) < TIER_ORDER.indexOf(tier);
  const floor = provider?.tiers?.find((s) => s.tier === tier);
  return !!floor && (own.cpu < floor.cpu || own.memory_gib < floor.memory_gib);
}

/** "Upgrading to Performance…" or, for a move down, "Changing spec to Standard…". */
export function specChangeLabel(t: Translate, change: ComputerSpecChange): string {
  const target = knownTier(change.target_tier);
  const from = knownTier(change.from_tier);
  const tier = tierLabel(t, normalizeTier(change.target_tier));
  // Up is told by name alone: a size of the user's own can be up in one part and down in another.
  return target && from && TIER_ORDER.indexOf(target) > TIER_ORDER.indexOf(from)
    ? t('computer.spec.upgrading', 'Upgrading to {{tier}}…', { tier })
    : t('computer.spec.changing', 'Changing spec to {{tier}}…', { tier });
}

/**
 * The inline "in progress" line: a spinner and the label, announced politely.
 * `asLabel` drops the live region where the line names a control, which
 * carries its own accessible name instead.
 */
export function SpecChangeProgress({
  change,
  className,
  asLabel = false,
}: {
  change: ComputerSpecChange;
  className?: string;
  asLabel?: boolean;
}) {
  const { t } = useTranslation();
  return (
    <span
      role={asLabel ? undefined : 'status'}
      aria-live={asLabel ? undefined : 'polite'}
      className={cn('inline-flex items-center gap-1.5', className)}
      style={{ color: 'var(--color-text-secondary)' }}
    >
      <span aria-hidden="true" className="inline-flex">
        <Loader size={12} className="text-(--color-accent-primary)" />
      </span>
      {specChangeLabel(t, change)}
    </span>
  );
}
