/**
 * The tier picker. Two dialogs choose a tier (changing a computer's spec,
 * and creating one), so the rows, their notes and the keyboard behaviour
 * live here rather than once per dialog.
 */
import { useTranslation } from 'react-i18next';

import { isPlatformMode } from '@/config/hostMode';
import type { ComputerSizeId, ResourceTier, WorkspaceCapacity, WorkspaceQuota } from '@/types/api';

import { RadioCardGroup, type RadioCardOption } from './radioCardGroup';
import {
  countedTier,
  isTierBlocked,
  knownTier,
  largerSlot,
  tierBlockReason,
  tierCapacity,
  tierFacts,
  tierLabel,
  type TierOffer,
  type Translate,
} from './tierUi';

interface TierRadioGroupProps {
  /** The sizes on offer, from {@link offeredTiers}. */
  offer: TierOffer;
  /** None is checked for a size of the user's own. */
  value: ComputerSizeId;
  onChange: (tier: ResourceTier) => void;
  /** Shown above the rows, and the group's accessible name. */
  label: string;
  /** Per-tier count quotas (platform mode only); null/undefined hides every quota note. */
  quota?: WorkspaceQuota | null;
  /**
   * The tier the computer is on now. It reads "Current" in place of a quota
   * note, and is never disabled: re-selecting it consumes no new slot,
   * mirroring the backend's skip.
   */
  currentTier?: ComputerSizeId | null;
  /**
   * An option ahead of the sizes for leaving the size to the plan, for a
   * computer the server sizes by it. `checked` while it is the selection,
   * in place of `value`; picking it calls `onSelect`, never `onChange`.
   */
  automatic?: { checked: boolean; onSelect: () => void };
  /** The size's disk does not hold what has to go on it. */
  tooSmall?: (tier: ResourceTier) => boolean;
}

/** The automatic option's value, which no tier can be. */
export const AUTOMATIC = 'automatic';

/**
 * The tier picker, one row per size. In platform mode a size the plan
 * excludes or whose slot is spent goes unselectable and says why, and one
 * line under the rows says what is left of the slot every larger size shares,
 * which a note on each would count three times.
 */
export function TierRadioGroup({
  offer,
  value,
  onChange,
  label,
  quota,
  currentTier = null,
  automatic,
  tooSmall,
}: TierRadioGroupProps) {
  const { t } = useTranslation();
  const sizes: RadioCardOption<ResourceTier>[] = offer.tiers.map((id) => {
    const capacity = tierCapacity(quota, id);
    return {
      value: id,
      title: tierLabel(t, id),
      facts: tierFacts(t, offer.specs.find((s) => s.tier === id)),
      // The current tier takes no new slot, so what is left of the quota
      // says nothing about it.
      note: tooSmall?.(id) ? t('computers:computer.move.tooSmall')
        : id === currentTier ? t('computers:computer.spec.current', 'Current') : blockNote(t, capacity),
      disabled: !!tooSmall?.(id) || (id !== currentTier && isTierBlocked(capacity)),
    };
  });
  const options: RadioCardOption<ResourceTier | typeof AUTOMATIC>[] = automatic
    ? [{ value: AUTOMATIC, title: t('computers:computer.tierAutomatic', 'Automatic (follows your plan)'), disabled: false }, ...sizes]
    : sizes;
  return (
    <div className="flex flex-col gap-1.5">
      <RadioCardGroup
        options={options}
        value={automatic?.checked ? AUTOMATIC : knownTier(value)}
        onChange={(choice) => (choice === AUTOMATIC ? automatic?.onSelect() : onChange(choice))}
        label={label}
        layout="rows"
      />
      <SlotNote quota={quota} currentTier={currentTier && countedTier(offer, currentTier)} />
    </div>
  );
}

/** What is left of the plan's slot for larger computers, or nothing where there is nothing to say. */
export function SlotNote({ quota, currentTier = null }: { quota?: WorkspaceQuota | null; currentTier?: ComputerSizeId | null }) {
  const { t } = useTranslation();
  // A computer already bigger than Small holds the slot itself, and the sizes
  // say what it can move to.
  const slot = isPlatformMode && (currentTier ?? 'standard') === 'standard' ? largerSlot(quota) : null;
  if (!slot) return null;
  return (
    <p className="text-xs" data-testid="tier-slot" style={{ color: 'var(--color-text-tertiary)' }}>
      {slotLine(t, slot)}
    </p>
  );
}

function blockNote(t: Translate, capacity: WorkspaceCapacity | null): string | null {
  const reason = tierBlockReason(capacity);
  if (reason === 'not_on_plan') return t('workspace.quotaNotOnPlan', 'Not on your plan');
  if (reason === 'used_up') return t('computers:workspace.quotaNoneLeft', 'None left');
  return null;
}

function slotLine(t: Translate, slot: WorkspaceCapacity): string {
  const count = slot.limit;
  const remaining = Math.max(0, slot.limit - slot.used);
  const small = tierLabel(t, 'standard');
  if (remaining === 0) {
    return t('computer.largerSlot.inUse', "Your plan's computer larger than {{small}} is in use.", { count, small });
  }
  if (slot.used > 0) {
    return t('computer.largerSlot.partly', 'Your plan includes {{count}} computers larger than {{small}}, {{remaining}} left.', {
      count,
      remaining,
      small,
    });
  }
  return t('computer.largerSlot.open', 'Your plan includes {{count}} computer larger than {{small}}.', { count, small });
}
