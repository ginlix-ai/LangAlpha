/**
 * `after:` and `before:` typed in a search, spelled as Slack, Gmail and GitHub
 * spell them: `after:2026-11-01`, `before:2026-11`, `after:7d`. A day is the
 * reader's own; `after:` counts from the start of what it names, and `before:`
 * stops there.
 */

export interface DateBounds {
  /** Inclusive. */
  since?: Date;
  /** Exclusive. */
  until?: Date;
}

export interface DatedQuery extends DateBounds {
  /** What was typed without the dates that were read. */
  text: string;
}

const TOKEN = /(^|\s)(after|before):(\S+)/gi;
const AGO = /^(\d{1,3})(d|w|m|y)$/i;
const DAY = /^(\d{4})(?:-(\d{1,2})(?:-(\d{1,2}))?)?$/;

/** The start of the day, month or year `value` names, or null for anything else. */
function startOf(value: string, now: Date): Date | null {
  const today = new Date(now.getFullYear(), now.getMonth(), now.getDate());
  const word = value.toLowerCase();
  if (word === 'today') return today;
  if (word === 'yesterday') return new Date(today.getFullYear(), today.getMonth(), today.getDate() - 1);
  const ago = AGO.exec(word);
  if (ago) {
    const n = Number(ago[1]);
    const [y, m, d] = [today.getFullYear(), today.getMonth(), today.getDate()];
    switch (ago[2]) {
      case 'd': return new Date(y, m, d - n);
      case 'w': return new Date(y, m, d - 7 * n);
      // Clamped to the month's end: a month before March 31 is not March 3.
      case 'm': return new Date(y, m - n, Math.min(d, new Date(y, m - n + 1, 0).getDate()));
      default: return new Date(y - n, m, Math.min(d, new Date(y - n, m + 1, 0).getDate()));
    }
  }
  const day = DAY.exec(value);
  if (!day) return null;
  const [year, month, date] = [Number(day[1]), Number(day[2] ?? 1), Number(day[3] ?? 1)];
  const at = new Date(year, month - 1, date);
  // A day no month has would roll into the next one.
  return at.getMonth() === month - 1 && at.getDate() === date ? at : null;
}

/** Reads the dates out of what was typed. One still being typed (`after:20`) stays text. */
export function readDates(query: string, now: Date): DatedQuery {
  const bounds: DateBounds = {};
  const text = query.replace(TOKEN, (whole, _space: string, side: string, value: string) => {
    const at = startOf(value, now);
    if (!at) return whole;
    bounds[side.toLowerCase() === 'after' ? 'since' : 'until'] = at;
    return ' ';
  });
  return { ...bounds, text: bounds.since || bounds.until ? text.replace(/\s+/g, ' ').trim() : query };
}

/** Whether `iso` falls in the bounds; a row with no time only where there are none. */
export function inBounds(iso: string | null | undefined, { since, until }: DateBounds): boolean {
  if (!since && !until) return true;
  const at = iso ? Date.parse(iso) : NaN;
  return !Number.isNaN(at) && (!since || at >= since.getTime()) && (!until || at < until.getTime());
}
