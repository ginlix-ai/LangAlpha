/**
 * How a wakeup reads, over the fields a listed wakeup and a notice of it
 * share: what sets it off and its times, all in the user's zone, with a
 * pack's kind worded by the pack (`wakeupKind`). The tray chip and the Status
 * panel compose their lines here; the transcript's rows and the quiet fold
 * compose theirs beside their components from the same parts, so the two say
 * one wakeup the same way.
 * Pure: the caller hands in `t`, the locale, the time and the zone.
 */
import type { TFunction } from 'i18next';
import { relativeTime } from '@/lib/format';
import { currentTimezoneName, deviceTimezone } from '@/lib/deviceTimezone';
import { epochMs } from '@/lib/elapsed';
import { cronToHuman } from '../../Automations/utils/cron';
import { formatDateTimeShort, formatUpcoming, zonedClock } from '../../Automations/utils/time';
import type { TriggerFields, Wakeup, WakeupCheck, WakeupLook } from '@/types/wakeups';
import type { WakeupChipNote, WakeupListLine } from '@/packs/slots/wakeups';
import { wakeupKind } from '../utils/wakeupKinds';
import type { ThreadReadings } from './chatView/threadReadings';

/** zh names for the exchange cities; any other zone reads as its English city. */
const ZH_CITIES: Record<string, string> = {
  New_York: '纽约', Chicago: '芝加哥', Toronto: '多伦多', London: '伦敦', Berlin: '柏林',
  Frankfurt: '法兰克福', Paris: '巴黎', Zurich: '苏黎世', Amsterdam: '阿姆斯特丹',
  Madrid: '马德里', Rome: '罗马', Hong_Kong: '香港', Shanghai: '上海', Tokyo: '东京',
  Seoul: '首尔', Taipei: '台北', Singapore: '新加坡', Kolkata: '加尔各答', Sydney: '悉尼',
};

/** An IANA zone's city: `America/New_York` is New York, or 纽约 in zh. */
export function zoneCity(zone: string, locale: string): string {
  const segment = zone.split('/').at(-1) ?? zone;
  if (locale.toLowerCase().startsWith('zh') && ZH_CITIES[segment]) return ZH_CITIES[segment];
  return segment.replaceAll('_', ' ');
}

/** The zone as Intl takes it, or undefined for one it does not know. An offset
 *  the agent set an `at` in arrives as `UTC-04:00`. */
function intlZone(zone: string | null | undefined): string | undefined {
  if (!zone) return undefined;
  for (const candidate of [zone, zone.replace(/^UTC(?=[+-])/, '')]) {
    try {
      new Intl.DateTimeFormat('en-US', { timeZone: candidate });
      return candidate;
    } catch { /* try the next spelling */ }
  }
  return undefined;
}

const dayByZone = new Map<string, Intl.DateTimeFormat>();

/** Whether two moments fall on one day in `zone`, or on this device's
 *  calendar without one: the one "today reads as the clock alone" rule. */
export function sameDay(a: Date, b: Date, zone: string | undefined): boolean {
  const key = zone ?? '';
  let format = dayByZone.get(key);
  if (!format) {
    format = new Intl.DateTimeFormat('en-CA', zone ? { timeZone: zone } : undefined);
    dayByZone.set(key, format);
  }
  return format.format(a) === format.format(b);
}

const WEEK_MS = 7 * 86_400_000;

/**
 * A moment in `zone`: the clock alone today, the weekday with it within the
 * week ahead, else the date. A moment more than a week gone reads by its date
 * too, since a weekday would name the coming one. No zone reads this device's.
 */
export function whenLabel(iso: string | null | undefined, zone: string | null | undefined, locale: string, now: number): string {
  const ms = epochMs(iso);
  if (ms === null) return '';
  const inZone = intlZone(zone);
  const d = new Date(ms);
  if (sameDay(d, new Date(now), inZone)) return zonedClock(d, locale, inZone);
  if (ms < now - WEEK_MS) return formatDateTimeShort(d, locale, inZone);
  return formatUpcoming(d, locale, now, inZone);
}

/** Whether `zone` is the user's own, a retired name matching the one that
 *  replaced it. No user zone is this device's, as their times read. */
function isHomeZone(zone: string, userTimezone: string | null): boolean {
  return currentTimezoneName(zone) === currentTimezoneName(userTimezone ?? deviceTimezone());
}

/**
 * What sets a wakeup off, in words, with its times in the user's zone. A
 * schedule kept in another zone says which. A pack's kind says it in the
 * pack's words, and a kind nothing in this build registers by its name. ''
 * for a trigger missing the field it needs.
 */
export function triggerText(w: TriggerFields, t: TFunction, locale: string, now: number, userTimezone: string | null): string {
  switch (w.kind) {
    case 'at':
      return w.at ? t('chatView:chat.wakeups.labelAt', { time: whenLabel(w.at, userTimezone, locale, now) }) : '';
    case 'cron': {
      if (!w.cron) return '';
      const schedule = cronToHuman(w.cron, t, locale);
      return w.timezone && !isHomeZone(w.timezone, userTimezone)
        ? t('chatView:chat.wakeups.labelRepeatZone', { schedule, zone: zoneCity(w.timezone, locale) })
        : t('chatView:chat.wakeups.labelRepeat', { schedule });
    }
    default: {
      const kind = wakeupKind(w.kind);
      return kind ? kind.trigger(w, t, locale) : w.kind;
    }
  }
}

/** Wakeups that can still fire, or whose fire has not reached the agent. */
export function isPending(w: Wakeup): boolean {
  return w.state === 'armed' || w.state === 'checking' || w.state === 'held' || w.state === 'held_usage' || w.state === 'held_plan';
}

/** The pending wakeups the chip counts, in listing order. */
export function pendingWakeups(wakeups: readonly Wakeup[] | null | undefined): Wakeup[] {
  return (wakeups ?? []).filter(isPending);
}

/** The soonest next fire among `wakeups`, or null when none is timed. */
export function nextFireAt(wakeups: readonly Wakeup[]): string | null {
  let best: string | null = null;
  let bestMs = Infinity;
  for (const w of wakeups) {
    const ms = epochMs(w.next_fire_at);
    if (ms !== null && ms < bestMs) {
      best = w.next_fire_at;
      bestMs = ms;
    }
  }
  return best;
}

/** What an armed wakeup becomes once past its window, for a kind that has one. */
function lapsesAs(w: Wakeup) {
  return w.state === 'armed' ? wakeupKind(w.kind)?.lapsesAs : undefined;
}

function lapsesAt(w: Wakeup): number | null {
  return lapsesAs(w) ? epochMs(w.expires_at) : null;
}

/**
 * The wakeups as they stand at `now`. The server settles a wakeup past its
 * window on its next sweep, and the view re-reads the list only on a change
 * it is told of, so one past its window would go on reading armed, with a
 * live Cancel. It reads lapsed here first. The same list comes back when none
 * has lapsed.
 */
export function wakeupsAt(wakeups: Wakeup[], now: number): Wakeup[] {
  const lapsed = (w: Wakeup) => { const ms = lapsesAt(w); return ms !== null && ms <= now; };
  if (!wakeups.some(lapsed)) return wakeups;
  return wakeups.map((w) => {
    const state = lapsed(w) ? lapsesAs(w) : undefined;
    return state ? { ...w, state, cancellable: false, next_fire_at: null } : w;
  });
}

/** When the next armed wakeup with a window lapses after `now`, or null. */
export function nextWakeupLapse(wakeups: readonly Wakeup[] | null | undefined, now: number): number | null {
  let next: number | null = null;
  for (const w of wakeups ?? []) {
    const ms = lapsesAt(w);
    if (ms !== null && ms > now && (next === null || ms < next)) next = ms;
  }
  return next;
}

/** The chip's words: how many are pending, and the next time when one is timed. */
export function chipLabel(
  pending: readonly Wakeup[],
  t: TFunction,
  locale: string,
  now: number,
  userTimezone: string | null,
): string {
  const count = pending.length;
  const next = nextFireAt(pending);
  if (!next) return count === 1 ? t('chatView:chat.wakeups.chip_one_untimed') : t('chatView:chat.wakeups.chip_other_untimed', { count });
  const time = whenLabel(next, userTimezone, locale, now);
  return count === 1 ? t('chatView:chat.wakeups.chip_one', { time }) : t('chatView:chat.wakeups.chip_other', { count, time });
}

/** The chip's own line, the next time alone (`2 · 3:30 PM`); `chipLabel`
 *  stays its accessible name. Untimed, it is that whole label. */
export function chipShortLabel(
  pending: readonly Wakeup[],
  t: TFunction,
  locale: string,
  now: number,
  userTimezone: string | null,
): string {
  const next = nextFireAt(pending);
  if (!next) return chipLabel(pending, t, locale, now, userTimezone);
  const time = whenLabel(next, userTimezone, locale, now);
  return t('chatView:chat.wakeups.chipShort', { count: pending.length, time });
}

/** What sets the wakeup off, for the line under its name. */
export function triggerLabel(w: Wakeup, t: TFunction, locale: string, now: number, userTimezone: string | null): string {
  return wakeupKind(w.kind)?.label?.(w, t, locale) ?? triggerText(w, t, locale, now, userTimezone);
}

/** The row's name: the agent's label, else what sets it off. */
export function wakeupTitle(w: Wakeup, t: TFunction, locale: string, now: number, userTimezone: string | null): string {
  return w.label ? t('chatView:chat.wakeups.rowTitle', { label: w.label }) : triggerLabel(w, t, locale, now, userTimezone);
}

function firedLabel(w: Wakeup, t: TFunction, locale: string, now: number, userTimezone: string | null): string {
  const base = t('chatView:chat.wakeups.stateFired', { time: whenLabel(w.fired_at, userTimezone, locale, now) });
  const detail = wakeupKind(w.kind)?.firedDetail?.(w, t, locale);
  return detail ? `${base} · ${detail}` : base;
}

/** Where the wakeup stands, for the line under its name. */
export function stateLabel(w: Wakeup, t: TFunction, locale: string, now: number, userTimezone: string | null): string {
  switch (w.state) {
    case 'armed': {
      if (lapsesAs(w)) {
        const when = relativeTime(w.expires_at, locale, now) || whenLabel(w.expires_at, userTimezone, locale, now);
        return t('chatView:chat.wakeups.stateLapses', { when });
      }
      const time = whenLabel(w.next_fire_at, userTimezone, locale, now);
      return w.fires_total > 1
        ? t('chatView:chat.wakeups.stateProgress', { done: w.fires_done, total: w.fires_total, time })
        : t('chatView:chat.wakeups.stateNext', { time });
    }
    case 'checking':
      return t('chatView:chat.wakeups.stateChecking');
    case 'held':
      return t('chatView:chat.wakeups.stateHeld');
    case 'held_usage':
      return t('chatView:chat.wakeups.stateHeldUsage');
    case 'held_plan':
      return w.plan_reset_at
        ? t('chatView:chat.wakeups.stateHeldPlan', { time: whenLabel(w.plan_reset_at, userTimezone, locale, now) })
        : t('chatView:chat.wakeups.stateHeldPlanUnknown');
    case 'fired':
      return firedLabel(w, t, locale, now, userTimezone);
    case 'finished':
      return t('chatView:chat.wakeups.stateFinished');
    case 'lapsed':
      return t('chatView:chat.wakeups.stateLapsed');
    case 'expired':
      return t('chatView:chat.wakeups.stateExpired');
    case 'cancelled':
      return t('chatView:chat.wakeups.stateCancelled');
    default:
      return w.state satisfies never;
  }
}

/** A timed wakeup in one line, for a quick look: when it is next due and what
 *  its last check came to, or where it stands. Null for a pack's kind, whose
 *  own lines say what it waits for. */
export function glanceLabel(w: Wakeup, t: TFunction, locale: string, now: number, userTimezone: string | null): string | null {
  if (w.kind !== 'at' && w.kind !== 'cron') return null;
  if (w.state !== 'armed') return stateLabel(w, t, locale, now, userTimezone);
  const next = t('chatView:chat.wakeups.stateNext', { time: whenLabel(w.next_fire_at, userTimezone, locale, now) });
  const last = w.check?.looks[0];
  return last ? `${next} · ${t(`chatView:chat.wakeups.glance.${last.state}`)}` : next;
}

/**
 * The words the wakeup nearest going off adds to the tray's chip, each read
 * at what the thread reads live (a pack's provider around it); null when no
 * wakeup's kind adds any.
 */
export function nearestChipNote(
  wakeups: readonly Wakeup[],
  readings: ThreadReadings,
  t: TFunction,
  locale: string,
): WakeupChipNote | null {
  let nearest: WakeupChipNote | null = null;
  for (const w of wakeups) {
    const note = wakeupKind(w.kind)?.chipNote?.(w, readings, t, locale) ?? null;
    if (note && (!nearest || note.distance < nearest.distance)) nearest = note;
  }
  return nearest;
}

/** The line a wakeup's kind adds under its state in a list, if any. */
export function wakeupListLine(w: Wakeup, readings: ThreadReadings, t: TFunction, locale: string): WakeupListLine | null {
  return wakeupKind(w.kind)?.listLine?.(w, readings, t, locale) ?? null;
}

/** What a wakeup's check looks at, for the line that opens it: what the last
 *  look came to and when, or what it will look at while none has run. */
export function checkSummary(check: WakeupCheck, t: TFunction, locale: string, now: number, userTimezone: string | null): string {
  const last = check.looks[0];
  if (!last) {
    if (check.kind === 'ask') return t('chatView:chat.wakeups.checkWeb');
    if (check.kind === 'agent') return t('chatView:chat.wakeups.checkAgent');
    return t('chatView:chat.wakeups.checkScript', { file: check.target.split('/').at(-1) });
  }
  return t('chatView:chat.wakeups.checkLast', {
    time: whenLabel(last.at, userTimezone, locale, now), found: lookLabel(last, t),
  });
}

/** What one look came to. A failure says whether it woke the agent, since the
 *  first alone may only be logged. */
export function lookLabel(look: WakeupLook, t: TFunction): string {
  return t(`chatView:chat.wakeups.look.${look.state === 'failed' && look.woke ? 'failed_woke' : look.state}`);
}

/** Whether the listing is read again every few minutes while one of these stands. */
export function wakeupsReread(wakeups: readonly Wakeup[]): boolean {
  return wakeups.some((w) => wakeupKind(w.kind)?.rereads?.(w));
}
