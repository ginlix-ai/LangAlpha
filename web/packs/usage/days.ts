import type { UsageDay } from './api';

/** `YYYY-MM-DD` of a date's calendar day as written, with no zone arithmetic. */
function iso(d: Date): string {
  return `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, '0')}-${String(d.getUTCDate()).padStart(2, '0')}`;
}

/**
 * Every day from `first` to `last` inclusive (both `YYYY-MM-DD`), with the
 * recorded ones filled in and the rest zero, so a quiet day shows as a gap
 * rather than vanishing. Bounded at `cap` days, keeping the latest.
 */
export function fillDays(recorded: readonly UsageDay[], first: string, last: string, cap = 366): UsageDay[] {
  const byDay = new Map(recorded.map((d) => [d.day, d]));
  const out: UsageDay[] = [];
  const end = new Date(`${last}T00:00:00Z`);
  for (let d = new Date(`${first}T00:00:00Z`); d <= end; d.setUTCDate(d.getUTCDate() + 1)) {
    const day = iso(d);
    out.push(byDay.get(day) ?? { day, turns: 0, cost_usd: 0 });
  }
  return out.slice(-cap);
}

/** Today's `YYYY-MM-DD` in an IANA zone. */
export function todayIn(timeZone: string, now: number): string {
  return new Intl.DateTimeFormat('en-CA', { timeZone, year: 'numeric', month: '2-digit', day: '2-digit' }).format(now);
}

/** The day `n - 1` days before `day`, so a range of `n` days ends on `day`. */
export function rangeStart(day: string, n: number): string {
  const d = new Date(`${day}T00:00:00Z`);
  d.setUTCDate(d.getUTCDate() - (n - 1));
  return iso(d);
}
