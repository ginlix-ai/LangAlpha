import type { PackWakeupFields, PackWakeupKinds } from '@/packs/wire';

/** The server's own kinds: a moment and a schedule. */
export type BaseWakeupKind = 'at' | 'cron';
/**
 * A wakeup's kind: the server's own, a pack's (`PackWakeupKinds`), or one a
 * pack this build does not carry added on the server, which reads by its
 * label or its name.
 */
export type WakeupKind = BaseWakeupKind | keyof PackWakeupKinds | (string & {});
export type WakeupState =
  | 'armed' | 'held' | 'held_usage' | 'held_plan' | 'fired' | 'finished' | 'lapsed' | 'expired' | 'cancelled';

/** One wakeup of a thread, as the listing reads it. A legacy row is a
 *  target set before wakeups: `wakeup_id` is its target id and `short_id` null. */
export interface Wakeup extends PackWakeupFields {
  wakeup_id: string;
  short_id: string | null;
  label: string | null;
  kind: WakeupKind;
  state: WakeupState;
  timezone: string | null;
  cron: string | null;
  at: string | null;
  until: string | null;
  next_fire_at: string | null;
  fires_done: number;
  fires_total: number;
  ends_at: string | null;
  expires_at: string | null;
  fired_at: string | null;
  /** When the Claude plan resets that a `held_plan` wakeup waits for. */
  plan_reset_at?: string | null;
  cancellable: boolean;
  legacy: boolean;
  created_at: string;
}

export interface WakeupsResponse {
  thread_id: string;
  user_timezone: string | null;
  wakeups: Wakeup[];
}

export type WakeupCancelOutcome = 'cancelled' | 'cancelled_in_flight' | 'too_late' | 'not_pending';

export interface WakeupCancelResponse {
  results: { wakeup_id: string; outcome: WakeupCancelOutcome }[];
  /** Null when the cancel committed but the listing after it could not be read. */
  wakeups: Wakeup[] | null;
}

/** One notice that fired, as a wake turn's metadata and a delivered event carry it. */
export interface WakeNotice extends PackWakeupFields {
  wakeup_id: string;
  short_id: string;
  label: string | null;
  kind: WakeupKind;
  notice: 'fire' | 'lapse';
  seq: number;
  total: number;
  last: boolean;
  skipped: number;
  fired_at: string;
  timezone?: string | null;
  cron?: string | null;
}

/** The fields a listed wakeup and a notice of it share that say what sets it
 *  off. `at` is the moment a one-time wakeup is for; a notice of one names
 *  the moment it fired, which is the same. */
export interface TriggerFields extends PackWakeupFields {
  kind: WakeupKind;
  at?: string | null;
  cron?: string | null;
  timezone?: string | null;
}

export interface WakeupMeta {
  v: 1;
  notices: WakeNotice[];
}

/** A thread's wakeups with the zone the user's own times read in. */
export interface WakeupList {
  items: Wakeup[];
  userTimezone: string | null;
}
