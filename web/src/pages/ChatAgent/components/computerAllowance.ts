/**
 * What a size comes to beside the user's other computers, for one whose
 * computers are held to totals: vCPU and memory over the ones running at once,
 * disk over every one kept. It reads as the server decides, so the form says
 * what a click would answer; the server still decides.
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
   * Why it does not fit: the size alone runs over, its disk does, or it does
   * beside what runs now, with the computer whose stop makes room (null where
   * no one computer's does). Null when it fits.
   */
  block: { why: 'size' | 'disk' } | { why: 'running'; stop: Computer | null } | null;
}

const RUNNING: readonly string[] = ['creating', 'starting', 'running', 'stopping'];
const PARTS: readonly AllowancePart[] = ['cpu', 'memory_gib', 'disk_gib'];
const NONE: ComputerSize = { cpu: 0, memory_gib: 0, disk_gib: 0 };

const total = (computers: readonly Computer[], part: AllowancePart) =>
  computers.reduce((sum, c) => sum + (c.spec ?? NONE)[part], 0);

/** `target` is the computer moving to `size`; none for a new one. */
export function fitAllowance(
  allowance: ComputerAllowance,
  computers: readonly Computer[],
  size: ComputerSize,
  target?: Pick<Computer, 'computer_id' | 'status' | 'spec'> | null,
): AllowanceFit {
  const limits: ComputerSize = { cpu: allowance.vcpu, memory_gib: allowance.memory_gib, disk_gib: allowance.disk_gib };
  const others = computers.filter((c) =>
    c.computer_id !== target?.computer_id && c.status !== 'deleted' && providerCountsTowardCap(c.kind));
  // A stopped computer runs nothing at its new size until it starts.
  const beside = target && !RUNNING.includes(target.status) ? [] : others.filter((c) => RUNNING.includes(c.status));
  // Only what the change raises is judged, so a computer over a limit can still get smaller.
  const over = (part: AllowancePart, sum: number) =>
    limits[part] !== -1 && sum > limits[part] && !(target?.spec && size[part] <= target.spec[part]);
  const uses = PARTS.map((part): AllowanceUse => {
    const used = total(part === 'disk_gib' ? others : beside, part);
    return { part, used, adds: size[part], limit: limits[part], over: over(part, used + size[part]) };
  });
  const [cpu, memory, disk] = uses;
  const runs = (running: readonly Computer[]) =>
    !over('cpu', total(running, 'cpu') + size.cpu) && !over('memory_gib', total(running, 'memory_gib') + size.memory_gib);

  if (!runs([])) return { uses, block: { why: 'size' } };
  if (disk.over) return { uses, block: { why: 'disk' } };
  if (!cpu.over && !memory.over) return { uses, block: null };
  const stop = beside
    .filter((c) => c.status === 'running' && runs(beside.filter((o) => o !== c)))
    // Home last, then the one that frees the least beyond what is needed.
    .sort((a, b) => Number(a.is_primary) - Number(b.is_primary)
      || (a.spec ?? NONE).cpu - (b.spec ?? NONE).cpu
      || (a.spec ?? NONE).memory_gib - (b.spec ?? NONE).memory_gib)[0] ?? null;
  return { uses, block: { why: 'running', stop } };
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
  return needsBiggerPlan(quota, tier) || (fit?.block?.why === 'size' && !!quota?.allowance?.can_grow);
}

/** The computer a click would stop first, or null. */
export function stopsFirst(fit: AllowanceFit | null): Computer | null {
  return fit?.block?.why === 'running' ? fit.block.stop : null;
}

/** A name short enough for a button. */
export function shortName(name: string): string {
  return name.length > 18 ? `${name.slice(0, 17).trimEnd()}…` : name;
}
