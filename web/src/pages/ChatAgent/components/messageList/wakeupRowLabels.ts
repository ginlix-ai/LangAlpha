/**
 * How a wakeup reads in the transcript: the row a wake turn opens with, the
 * row a notice delivered into a running turn draws, and the quiet checks'
 * fold. Composed from the trigger words the Status panel reads
 * (`wakeupLabels.ts`) for the server's own kinds, in the same zone, and from
 * a pack's words for its kinds (`wakeupKinds`). Pure: the caller hands in
 * `t`, the locale, the time and the zone.
 */
import type { TFunction } from 'i18next';
import { epochMs } from '@/lib/elapsed';
import { formatList } from '@/lib/format';
import { formatDateTimeShort } from '../../../Automations/utils/time';
import type { WakeupArrival } from '@/types/chat';
import type { WakeNotice } from '@/types/wakeups';
import { sameDay, triggerText, zonedClock } from '../wakeupLabels';
import type { QuietCheck } from './quietChecks';
import { isBaseWakeupKind } from '../../utils/wakeupKinds';
import { packWakeupKind } from './wakeupKinds';

/** What set a notice off, in words, for one the agent gave no label. A kind
 *  nothing in this build names reads as the kind itself. */
function noticeTrigger(notice: WakeNotice, t: TFunction, locale: string, now: number, zone: string): string {
  if (isBaseWakeupKind(notice.kind)) return triggerText({ ...notice, at: notice.fired_at || null }, t, locale, now, zone);
  const kind = packWakeupKind(notice.kind);
  return kind ? kind.trigger(notice, t, locale) : notice.kind;
}

/** One notice's name: the agent's label, else what set it off, and which
 *  check of a series it is. */
export function noticeName(notice: WakeNotice, t: TFunction, locale: string, now: number, zone: string): string {
  const name = notice.label?.trim() || noticeTrigger(notice, t, locale, now, zone) || notice.short_id;
  if (notice.total <= 1) return name;
  const check = t('chatView:chat.wakeups.check', { n: notice.seq, total: notice.total });
  return name ? `${name} · ${check}` : check;
}

/**
 * A wakeup row's text, when no pack's row claims it (`wakeupRowFace`): a wake
 * names every notice that started the turn, each as its kind words it, and a
 * delivered row names its one notice.
 */
export function wakeupRowText(arrival: WakeupArrival, t: TFunction, locale: string, now: number, zone: string): string {
  const { notices } = arrival;
  if (notices.length === 0) return t('toolArtifact:tool.scheduleWakeup');
  const names = notices.map((n) => packWakeupKind(n.kind)?.clause?.(n, t, locale) ?? noticeName(n, t, locale, now, zone));
  const label = formatList(names, locale);
  if (arrival.source === 'delivered') return t('chatView:chat.wakeups.arrived', { label });
  // A wake of one kind's notices alone reads in that kind's words, if it has its own.
  const [first] = notices;
  const woke = notices.every((n) => n.kind === first.kind) ? packWakeupKind(first.kind)?.woke : undefined;
  return woke ? woke(label, t) : t('chatView:chat.wakeups.woke', { labels: label });
}

/** A check's time, on this device's clock as the rest of the transcript's
 *  are: the clock today, the date with it before. */
export function checkTime(ms: number | undefined, locale: string, now: number): string {
  if (ms === undefined) return '';
  const d = new Date(ms);
  return sameDay(d, new Date(now), undefined) ? zonedClock(d, locale, undefined) : formatDateTimeShort(d, locale);
}

/** When a check ran: its turn's start, else when its first notice fired. */
export function checkAt(check: QuietCheck): number | undefined {
  return check.startedAt ?? epochMs(check.notices[0]?.fired_at) ?? undefined;
}

/** One check, as its fold lists it: with the agent's line on what it
 *  checked when it ended quietly. */
export function quietEntryText(check: QuietCheck, t: TFunction, locale: string, now: number, zone: string): string {
  const { end } = check;
  return t(`chatView:chat.wakeups.${end.kind}Entry`, {
    time: checkTime(checkAt(check), locale, now),
    labels: formatList(check.notices.map((n) => noticeName(n, t, locale, now, zone)), locale),
    ...(end.kind === 'quiet' && { status: end.status }),
  });
}

/** The fold's header: how many checks, how they ended, and the last one's
 *  time. A run's checks all ended alike. */
export function quietHeaderText(checks: readonly QuietCheck[], t: TFunction, locale: string, now: number): string {
  const last = checks.at(-1);
  if (!last) return '';
  const { kind } = last.end;
  const time = checkTime(checkAt(last), locale, now);
  return checks.length === 1
    ? t(`chatView:chat.wakeups.${kind}_one`, { time })
    : t(`chatView:chat.wakeups.${kind}_other`, { count: checks.length, time });
}
