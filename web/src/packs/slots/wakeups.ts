import type { TFunction } from 'i18next';
import type { ThreadReadings } from '@/pages/ChatAgent/components/chatView/threadReadings';
import type { TriggerFields, Wakeup, WakeupState } from '@/types/wakeups';
import type { PackWakeupFields } from '../wire';

/** The few words a wakeup adds to the tray's chip, which shows the nearest one's. */
export interface WakeupChipNote {
  /** Beside the chip's count and time, and alone when the chip is short of room. */
  text: string;
  /** All a tight chip has room for. */
  short: string;
  /** How far it still is from going off, any scale its kind keeps; the smallest is shown. */
  distance: number;
}

/** A line under a listed wakeup's state, with how far along it is toward going off. */
export interface WakeupListLine {
  text: string;
  /** 0 to 1, drawn as a bar under the line; null for no bar. */
  progress: number | null;
}

/**
 * How one kind of wakeup a pack adds reads outside the transcript (the
 * Status panel, the tray's chip, the listing's re-reads), by the kind the
 * server sends. A kind no pack in this build registers reads as its label,
 * else as its name, and is timed like the server's own.
 */
export interface WakeupKindEntry {
  /** What sets it off, in words, over the fields a listing and a notice share; '' for nothing to say. */
  trigger(w: TriggerFields, t: TFunction, locale: string): string;
  /** The line under a listed one's name, where it says more than `trigger`. */
  label?(w: Wakeup, t: TFunction, locale: string): string;
  /**
   * What an armed one becomes once past its `expires_at` unfired, which
   * the view shows before the server's sweep settles it; while armed it
   * reads as lapsing then. Absent for a kind that never lapses.
   */
  lapsesAs?: WakeupState;
  /** What a fired one adds after its time; null for nothing. */
  firedDetail?(w: Wakeup, t: TFunction, locale: string): string | null;
  /** Whether the listing is read again every few minutes while it stands: what it waits on moves with no event to say so. */
  rereads?(w: Wakeup): boolean;
  chipNote?(w: Wakeup, readings: ThreadReadings, t: TFunction, locale: string): WakeupChipNote | null;
  listLine?(w: Wakeup, readings: ThreadReadings, t: TFunction, locale: string): WakeupListLine | null;
}

/** How a pack reads a target set before wakeups into a notice of one of its kinds. */
export interface LegacyTargetReader {
  kind: string;
  /** The notice's fields, read off the target's untrusted entry. */
  fields(raw: Readonly<Record<string, unknown>>): PackWakeupFields;
}

/**
 * What a pack's kinds of wakeup are, from `src/packs/<name>/slots/wakeups.ts`.
 * UI-free, so the session reads it beside the labels: the transcript draws
 * them from `chat.wakeups`. `noticeFields` reads what the pack adds to every
 * notice (`PackWakeupFields`) off its untrusted form, null where absent, so
 * every notice carries the field. `legacyTarget` reads the targets set before
 * wakeups (`market_target`, `market_alert`), which at most one pack does.
 */
export interface WakeupsPart {
  kinds?: Readonly<Record<string, WakeupKindEntry>>;
  noticeFields?(raw: Readonly<Record<string, unknown>>): PackWakeupFields;
  legacyTarget?: LegacyTargetReader;
}
