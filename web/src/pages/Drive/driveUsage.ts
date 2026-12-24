import type { TFunction } from 'i18next';
import { formatBytes } from '@/lib/format';
import type { DriveUsage } from '@/types/drive';

/**
 * Whether the space draws on an allowance others share: a team or
 * organization space counts against the organization's whole allowance.
 */
export function sharesAllowance(usage: DriveUsage): boolean {
  return usage.pool_bytes != null;
}

/** The bytes counted against `max_bytes`: every shared space's together, or a personal space's own. */
export function usedBytes(usage: DriveUsage): number {
  return usage.pool_bytes ?? usage.bytes;
}

/** The allowance's cap and the bytes still free under it; null where it has no cap. */
export function allowance(usage: DriveUsage): { max: number; left: number } | null {
  return usage.max_bytes === null ? null : { max: usage.max_bytes, left: Math.max(0, usage.max_bytes - usedBytes(usage)) };
}

/** Bytes still free under the allowance; null where it has no cap. */
export function roomLeft(usage: DriveUsage): number | null {
  return allowance(usage)?.left ?? null;
}

/**
 * The i18next context of a sentence about the allowance: `shared` where it
 * is the one the organization's spaces share, whose words name the
 * organization (`org`) rather than the person's own Drive.
 */
export function allowanceContext(shared: boolean): 'shared' | undefined {
  return shared ? 'shared' : undefined;
}

/** What the space has used of its allowance, as the list's foot says it; `orgName` names a shared one. */
export function usageLine(t: TFunction, usage: DriveUsage, locale: string, orgName: string): string {
  const used = formatBytes(usedBytes(usage), locale);
  const context = allowanceContext(sharesAllowance(usage));
  return usage.max_bytes === null
    ? t('drive:usage.usedNoCap', { used, org: orgName, context })
    : t('drive:usage.used', { used, max: formatBytes(usage.max_bytes, locale), org: orgName, context });
}

/** `usage` once `more` bytes have landed, counted where the allowance counts them. */
export function usageAfter(usage: DriveUsage, more: number): DriveUsage {
  return sharesAllowance(usage)
    ? { ...usage, bytes: usage.bytes + more, pool_bytes: usedBytes(usage) + more }
    : { ...usage, bytes: usage.bytes + more };
}
