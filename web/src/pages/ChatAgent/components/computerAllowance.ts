/**
 * What a size comes to beside the user's other computers, for one whose
 * computers are held to totals: the vCPU, memory and disk of every one,
 * running or stopped. It reads as the server decides, so the form says what a
 * click would answer; the server still decides.
 */
import type { Computer, ComputerAllowance, ComputerSize, ComputerTierSpec, ResourceTier, WorkspaceQuota } from '@/types/api';

import { providerCountsTowardCap } from './providerUi';
import { needsBiggerPlan, sizeOf } from './tierUi';

export type AllowancePart = keyof ComputerSize;

export interface AllowanceUse {
  part: AllowancePart;
  /** What the user's other computers hold of it. */
  used: number;
  /** What this size adds. */
  adds: number;
  /** -1 is unlimited. */
  limit: number;
  over: boolean;
}

export interface AllowanceFit {
  uses: AllowanceUse[];
  /**
   * Why it does not fit: the size alone is more than the plan has, the other
   * computers leave too little for it, or too little for any. Null when it
   * fits.
   */
  block: 'size' | 'left' | 'full' | null;
}

const PARTS: readonly AllowancePart[] = ['cpu', 'memory_gib', 'disk_gib'];
/** A Small: with less left than this, no smaller size would fit either. */
const LEAST: ComputerSize = { cpu: 1, memory_gib: 2, disk_gib: 5 };

/** `target` is the computer moving to `size`; none for a new one. */
export function fitAllowance(
  allowance: ComputerAllowance,
  computers: readonly Computer[],
  size: ComputerSize,
  target?: Pick<Computer, 'computer_id' | 'spec'> | null,
): AllowanceFit {
  const limits: ComputerSize = { cpu: allowance.vcpu, memory_gib: allowance.memory_gib, disk_gib: allowance.disk_gib };
  const others = computers.filter((c) =>
    c.computer_id !== target?.computer_id && c.status !== 'deleted' && providerCountsTowardCap(c.kind));
  const uses = PARTS.map((part): AllowanceUse => {
    const used = others.reduce((sum, c) => sum + (c.spec?.[part] ?? 0), 0);
    const limit = limits[part];
    // Only what the change raises is judged, so a computer over a limit can still get smaller.
    const raised = !target?.spec || size[part] > target.spec[part];
    return { part, used, adds: size[part], limit, over: raised && limit !== -1 && used + size[part] > limit };
  });
  const over = uses.filter((u) => u.over);
  const block = !over.length ? null
    : over.some((u) => u.adds > u.limit) ? 'size'
      : over.some((u) => u.limit - u.used < LEAST[u.part]) ? 'full' : 'left';
  return { uses, block };
}

/** What `target` at the named size `tier` comes to; null for a user not held
 *  to totals, or while the size's numbers are unknown. */
export function fitTier(
  quota: WorkspaceQuota | null | undefined,
  computers: readonly Computer[],
  target: Computer,
  specs: readonly ComputerTierSpec[],
  tier: ResourceTier,
): AllowanceFit | null {
  const size = sizeOf(specs, tier);
  return quota?.allowance && size ? fitAllowance(quota.allowance, computers, size, target) : null;
}

/** Whether only a bigger plan opens `tier`, by the plan's named sizes or by
 *  the totals `fit` was read off. */
export function planTooSmall(quota: WorkspaceQuota | null | undefined, tier: ResourceTier, fit: AllowanceFit | null): boolean {
  return needsBiggerPlan(quota, tier) || (fit?.block === 'size' && !!quota?.allowance?.can_grow);
}
