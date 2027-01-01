/**
 * One slot of a background job's live progress, as the server sends it on
 * the feed's `command_progress` and the thread's progress read.
 *
 * Each record is a snapshot of its slot (`kind` + `id`) and replaces the last
 * one whole, except `data`: the server sends a pack's payload at most every
 * five seconds, so a record without it keeps the slot's last. Progress comes
 * from the job's own code, so every field is cleaned and clamped again here
 * and drawn as plain text.
 */

import { grouped, percent } from '@/lib/format';

export type ProgressState = 'running' | 'done' | 'error';

export interface ProgressRecord {
  /** `progress`, or a pack's `<pack>.<name>`. */
  kind: string;
  /** The writer's slot within the job; `''` is the job's status line. */
  id: string;
  label?: string;
  done?: number;
  total?: number;
  percent?: number;
  message?: string;
  state?: ProgressState;
  /** A pack kind's own payload, untrusted JSON. */
  data?: ProgressData;
}

/** A slot's name within its job. */
export type SlotName = Pick<ProgressRecord, 'kind' | 'id'>;

export type ProgressData = Readonly<Record<string, unknown>>;

/** How much room a job's progress is drawn in: `compact` draws fewer slots in smaller type. */
export type ProgressDensity = 'regular' | 'compact';

/** A slot with no new line for this long is drawn as stale. */
export const STALE_AFTER_MS = 60_000;

export const DEFAULT_KIND = 'progress';

// The server's limits, held again in case a record reaches the page another way.
const TEXT_MAX = 200;
/**
 * The most `data` kept, as this page measures it. The server keeps 4 KB as
 * Python writes it, and refuses the rest; a number can print up to about four
 * times longer here (Python's `1e+20` is twenty-one digits in JavaScript, its
 * `1e-06` is `0.000001`), so the page bounds what it holds without deciding
 * again what the server let through.
 */
const DATA_GUARD = 4 * 4096;
/** The server's `_KIND`: `progress`, or a pack's `<pack>.<name>`. */
export const KIND_PATTERN = /^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)?$/;
/** The server's `_ID`, which `''` (the job's status line) also passes. */
const ID_PATTERN = /^[A-Za-z0-9_.:-]{1,64}$/;

// C0 but tab, DEL, C1, the bidirectional marks and overrides, the line and
// paragraph separators, and the zero-width and invisible characters, as the
// server's `_STRIP` takes them out.
// eslint-disable-next-line no-control-regex
const UNSAFE = /[\u0000-\u0008\u000a-\u001f\u007f-\u009f\u061c\u200b-\u200f\u2028-\u202e\u2060-\u2064\u2066-\u2069\ufeff]/g;

/** Cut to `max` characters by code point, as the server counts them, so an emoji is never split. */
function text(value: unknown, max: number): string | undefined {
  if (typeof value !== 'string') return undefined;
  const clean = value.replace(/\t/g, ' ').replace(UNSAFE, '');
  if (clean.length <= max) return clean;
  const chars = Array.from(clean);
  return chars.length > max ? chars.slice(0, max).join('') : clean;
}

export function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return !!value && typeof value === 'object' && !Array.isArray(value);
}

function finite(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}

/**
 * The payload's size measured as the server does: compact JSON with every
 * character past ASCII escaped, so six bytes each (`\u754c`) and twelve for
 * an astral one. Numbers print differently in the two languages, hence the
 * guard's slack.
 */
function dataSize(json: string): number {
  return json.length + 5 * (json.match(/[\u007f-\uffff]/g)?.length ?? 0);
}

function plainObject(value: unknown): ProgressData | undefined {
  if (!isRecord(value)) return undefined;
  try {
    return dataSize(JSON.stringify(value)) <= DATA_GUARD ? value : undefined;
  } catch {
    return undefined;
  }
}

/**
 * A record placed in time: `at` is the server's time of it (epoch seconds),
 * which alone orders two records of one slot, and `ageMs` how old it was when
 * the page took it, which this page's own clock counts staleness from.
 */
export interface TimedRecord {
  readonly record: ProgressRecord;
  readonly at: number;
  readonly ageMs: number;
}

/** A slot's name as the app keeps it, or null for one the server would have dropped: not an object, or a bad kind or id. */
export function cleanSlotName(raw: unknown): SlotName | null {
  if (!isRecord(raw)) return null;
  const kind = raw.kind ?? DEFAULT_KIND;
  const id = raw.id ?? '';
  if (typeof kind !== 'string' || !KIND_PATTERN.test(kind)) return null;
  if (typeof id !== 'string' || (id && !ID_PATTERN.test(id))) return null;
  return { kind, id };
}

/**
 * A wire record as the app keeps it, or null for one it cannot place: not an
 * object, or a kind or slot id the server would have dropped.
 */
export function cleanRecord(raw: unknown): ProgressRecord | null {
  const name = cleanSlotName(raw);
  if (!name || !isRecord(raw)) return null;
  const record: ProgressRecord = { kind: name.kind, id: name.id };
  const label = text(raw.label, TEXT_MAX);
  if (label) record.label = label;
  const message = text(raw.message, TEXT_MAX);
  if (message) record.message = message;
  const done = finite(raw.done);
  if (done !== undefined) record.done = done;
  const total = finite(raw.total);
  if (total !== undefined) record.total = total;
  const percent = finite(raw.percent);
  if (percent !== undefined) record.percent = percent;
  if (raw.state === 'running' || raw.state === 'done' || raw.state === 'error') record.state = raw.state;
  const data = plainObject(raw.data);
  if (data) record.data = data;
  return record;
}

/**
 * A record of a progress read: the slot's latest, with its own server `at`
 * and `age_s`, the seconds since that `at` when the read answered. Null for
 * one it cannot place, or place in time.
 */
export function cleanSnapshotRecord(raw: unknown): TimedRecord | null {
  const record = cleanRecord(raw);
  if (!record || !isRecord(raw)) return null;
  const at = finite(raw.at);
  if (at === undefined) return null;
  const ageS = finite(raw.age_s);
  return { record, at, ageMs: ageS !== undefined && ageS > 0 ? ageS * 1000 : 0 };
}

/** The slot a record fills within its job. */
export function slotKey(record: Pick<ProgressRecord, 'kind' | 'id'>): string {
  return `${record.kind}:${record.id}`;
}

/** How far along a slot is, 0 to 1, or null when it does not say. */
export function fractionOf(record: ProgressRecord): number | null {
  if (record.total !== undefined && record.total > 0 && record.done !== undefined) {
    return Math.max(0, Math.min(1, record.done / record.total));
  }
  if (record.percent !== undefined) return Math.max(0, Math.min(1, record.percent / 100));
  return null;
}

/**
 * How far along a slot is in whole percent, or null when it does not say.
 * Floored with a hair's allowance, so 29 of 100 reads 29, never the 28 that
 * `0.29 * 100` (28.999…) would floor to; 100 only once the counts or the
 * percent say it is complete, which the allowance alone never reaches. The
 * counts are divided before scaling, so huge ones cannot overflow.
 */
export function wholePercent(record: ProgressRecord): number | null {
  const { done, total, percent: given } = record;
  const counted = total !== undefined && total > 0 && done !== undefined;
  const value = counted ? (done / total) * 100 : given;
  if (value === undefined) return null;
  const complete = counted ? done >= total : value >= 100;
  return complete ? 100 : Math.max(0, Math.min(99, Math.floor(value + 1e-9)));
}

/** Whether the slot's writer ended it, done or failed. */
export function slotEnded(record: ProgressRecord): boolean {
  return record.state === 'done' || record.state === 'error';
}

/** Whether a running slot has gone quiet since `heardAt`, on this page's clock. An ended slot is never stale. */
export function isStale(heardAt: number, record: ProgressRecord, now: number): boolean {
  return !slotEnded(record) && now - heardAt > STALE_AFTER_MS;
}

/**
 * The parts of a slot's generic line: its label, how far along (the count and
 * the whole percent, which are drawn whole), and its message. Each is absent
 * when the slot does not say it.
 */
export interface ProgressParts {
  label?: string;
  amount?: string;
  message?: string;
}

export function progressParts(record: ProgressRecord, locale: string): ProgressParts {
  const amount: string[] = [];
  const { done, total } = record;
  const whole = wholePercent(record);
  if (done !== undefined && total !== undefined && total > 0) amount.push(`${grouped(done, locale)}/${grouped(total, locale)}`);
  else if (done !== undefined) amount.push(grouped(done, locale));
  if (whole !== null) amount.push(percent(whole / 100, locale));
  const parts: ProgressParts = {};
  if (record.label) parts.label = record.label;
  if (amount.length) parts.amount = amount.join(' · ');
  if (record.message) parts.message = record.message;
  return parts;
}
