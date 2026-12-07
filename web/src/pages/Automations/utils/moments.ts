import {
  type CalendarDate,
  type Disambiguation,
  fromAbsolute,
  Time,
  toCalendarDate,
  toCalendarDateTime,
  toZoned,
} from '@internationalized/date';
import { SLOT_MINUTES, type TimeOfDay } from './timeOfDay';

/** The first quarter hour at least `leadMinutes` from now. */
export function nextSlot(now: Date, leadMinutes = SLOT_MINUTES): Date {
  const step = SLOT_MINUTES * 60_000;
  return new Date(Math.ceil((now.getTime() + leadMinutes * 60_000) / step) * step);
}

/** The calendar day a clock in `tz` shows at `at`. */
export const dayIn = (at: Date, tz: string): CalendarDate => toCalendarDate(fromAbsolute(at.getTime(), tz));

export function timeIn(at: Date, tz: string): TimeOfDay {
  const { hour, minute } = fromAbsolute(at.getTime(), tz);
  return { hour, minute };
}

/**
 * The instant a clock in `tz` reads `t` on `day`. The library's default
 * ('compatible') resolves a wall time the way the server's zoneinfo does
 * (fold=0): a time the clock reads twice, as it falls back, is its first
 * occurrence, and a time it skips, as it springs forward (in some zones at
 * midnight), lands as far past the jump as it was meant to be past the
 * skipped hour: 2:30 on a New York spring-forward day is 3:30.
 */
export const instantAt = (day: CalendarDate, t: TimeOfDay, tz: string, disambiguation?: Disambiguation): Date =>
  toZoned(toCalendarDateTime(day, new Time(t.hour, t.minute)), tz, disambiguation).toDate();

/** The first instant after `now` at which a clock in `tz` reads `t` on
 *  `day`, or undefined once it has gone. As the clock falls back, a repeated
 *  time whose first pass is gone still comes round a second time that day. */
export const nextOnDay = (day: CalendarDate, t: TimeOfDay, tz: string, now: Date): Date | undefined =>
  [instantAt(day, t, tz), instantAt(day, t, tz, 'later')].find((at) => at > now);

/** The same wall-clock reading in another zone: 2:15 PM in London becomes
 *  2:15 PM in Tokyo, the way a calendar treats an event's changed zone. */
export function rezone(at: Date, from: string, to: string): Date {
  return instantAt(dayIn(at, from), timeIn(at, from), to);
}
