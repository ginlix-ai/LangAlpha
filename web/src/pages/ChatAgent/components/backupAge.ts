import { clockOrDate, relativeTime } from '@/lib/format';

/**
 * How long ago a backup was taken, for "the backup taken {{time}}". Empty
 * under a minute, where it would read "taken now": the sentence then goes
 * without the time.
 */
export function backupAge(at: string | null | undefined, locale: string, now: number): string {
  const ms = at ? new Date(at).getTime() : Number.NaN;
  if (Number.isNaN(ms) || Math.abs(now - ms) < 60_000) return '';
  return relativeTime(ms, locale, now);
}

/**
 * The day a backup is of, for "its backed-up files from {{when}}". Empty
 * when the time is not known, and the sentence goes without it.
 */
export function backupDay(at: string | null | undefined, locale: string, now: number): string {
  const ms = at ? new Date(at).getTime() : Number.NaN;
  return Number.isNaN(ms) ? '' : clockOrDate(ms, locale, now);
}
