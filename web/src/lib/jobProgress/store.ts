/**
 * The live progress of every background job this page has heard of, keyed by
 * command id (`bg-<hex>`, one per job). Fed by the feed's `command_progress`,
 * a job's in its call and after hand-off alike, and by the thread's progress
 * read. Kept apart from the transcript, so a tick (up to a few a second per
 * job) re-renders only the readers of the job that moved: each job is a new
 * object when it changes and the same one otherwise.
 *
 * What ends a job is decided here, in the `sync*` functions, and the code
 * that hears of a result, a listing or a read only forwards it. An ended job
 * is kept as ended until the sweep forgets it, so nothing heard late reopens
 * it, with one exception: a job only a read ended, which a newer live record
 * reopens (`syncThreadProgress`).
 *
 * A job is found by its call as well as its command, and call ids repeat
 * across threads and agent lanes (Kimi numbers them `functions.Bash:0` afresh
 * in each), so a call is named by its thread, its lane and its id. A provider
 * may reuse a call id across turns too, so a job whose own call already
 * returned (`pastCall`) is never ended by a call's result, and never takes the
 * call back from another job that holds it: that is the later call's.
 */
import { useSyncExternalStore } from 'react';
import { registerAuthReset } from '@/lib/authResets';
import type { CommandRun } from '@/types/commands';
import {
  isStale,
  slotEnded,
  slotKey,
  wholePercent,
  type ProgressData,
  type ProgressRecord,
  type SlotName,
  type TimedRecord,
} from './records';

/** Which job a write is for, and what the page may not know of it yet. */
export interface JobRef {
  commandId: string;
  toolCallId?: string;
  /** The thread it runs in, which scopes its call and lets the thread's progress read end it. */
  threadId?: string;
  /** The lane its call runs on: `main`, or `task:<id>` for a subagent's. */
  agent?: string;
}

/**
 * A tool call as a surface names it: its thread, the lane it runs on (`main`
 * or `task:<id>`), and its id.
 */
export interface ToolCallRef {
  threadId: string | null | undefined;
  agent: string;
  toolCallId: string | null | undefined;
}

export interface JobSlot {
  readonly key: string;
  /** The slot's latest record, without its `data`: that is `data` alone. */
  readonly record: ProgressRecord;
  /** The slot's last `data`, which a record without one keeps. */
  readonly data: ProgressData | undefined;
  /**
   * Which slot of this name it is: a slot removed and opened again is a new
   * one, which a renderer keyed by it starts afresh; an update keeps it.
   */
  readonly gen: number;
  /** The server's time of the record, epoch seconds: an older record never replaces it. */
  readonly at: number;
  /**
   * When the record was written, on this page's clock. The record sent again
   * unchanged moves `slotHeardAt` instead, which is what staleness counts from.
   */
  readonly heardAt: number;
}

export interface JobProgress extends Readonly<JobRef> {
  /** In the server's order: when each slot first appeared. */
  readonly slots: readonly JobSlot[];
  /** The job ended: it draws nothing, and nothing later reopens it. */
  readonly ended: boolean;
  /** The last change, or the end, which the store forgets an ended job a while after. */
  readonly updatedAt: number;
}

/** A job of the thread's progress read, its records cleaned. */
export interface ReadJob {
  commandId: string;
  toolCallId?: string;
  /** The lane its call runs on, as the read names it. */
  agent?: string;
  records: readonly TimedRecord[];
}

/**
 * An ended job is forgotten this long after its end, and a running one this
 * long after the page last heard of it: a live record, a read or a listing
 * that names it. A running job's progress is read again well inside it
 * (`useThreadProgress`), so a job quiet that long is still kept while it runs.
 */
export const FORGET_AFTER_MS = 15 * 60_000;
/**
 * A progress read that answers this long after it set out is not laid over
 * the store: what it says is that old, and the feed and the next read say it
 * better. This bounds how long a removal must be kept (`removedAt`).
 */
export const READ_LATE_MS = 60_000;
const SWEEP_EVERY_MS = 60_000;
const SLOTS_MAX = 16;
const NO_SLOTS: readonly JobSlot[] = [];
/** The lane of a job heard of with no lane named, which a call of any lane falls back to. */
const LANE_UNKNOWN = '';

let jobs = new Map<string, JobProgress>();
/** `thread\ncall` → lane → command id. */
let byToolCall = new Map<string, Map<string, string>>();
/** When the page last heard of each job, which a contact that changes nothing moves too. */
let heardOf = new Map<string, number>();
/** Jobs ended only because a read left them out, which a newer live record reopens. */
let readEnded = new Set<string>();
/**
 * Running jobs whose call already returned: handed off, or set aside, and when
 * the page last heard so. A call returns once, so a later result under the
 * same call id is another call's, a later turn's that reused the id, and never
 * ends them. A job the store holds keeps its mark as long as itself; a mark
 * with no job (a command that has shown no progress yet) waits for a first
 * frame `FORGET_AFTER_MS` from when it was last heard, as a quiet job is kept.
 */
let pastCall = new Map<string, number>();
/** A slot's latest removal: the server's time of it, and when the page heard it. */
interface Removal {
  at: number;
  heardAt: number;
}
/**
 * Per job, each slot the server removed, so a read that saw the slot before
 * the removal cannot put it back. A removal is kept only while such a read
 * can still land: one heard before the thread's last read set out, or more
 * than `READ_LATE_MS` ago, is let go, since a read older than either is not
 * laid over (`syncThreadProgress`).
 */
let removedAt = new Map<string, Map<string, Removal>>();
/** Per thread, when the last progress read laid over the store set out. */
let lastReadFrom = new Map<string, number>();
/** What a job's last progress read saw, and when the page heard it. */
interface ReadSeen {
  /** The newest server time among its records: the server had written every event up to it. */
  at: number;
  keys: ReadonlySet<string>;
  heardAt: number;
}
/**
 * Per job, what its last progress read saw. The server writes a job's
 * snapshot and sends its event in one step, so a live record no newer than
 * the read's newest, of a slot the read left out, is a frame still on its
 * way when the read landed, about a slot the server had removed since: not
 * laid over, or it could take a slot's room the read gave another. Kept as
 * long as a removal (`READ_LATE_MS`).
 */
let readSeen = new Map<string, ReadSeen>();
/** The generation the next new slot takes (`JobSlot.gen`). */
let nextGen = 1;
/**
 * Commands a listing found settled while the store held no job of them, and
 * when the page heard so. A progress read that set out before then, or a
 * frame the server sent before the end, can still land and would draw the
 * command running; neither is laid over while this is kept, `READ_LATE_MS`,
 * past which no such read is. Apart from the jobs, so a listing of every past
 * command draws nothing.
 */
let settledUnseen = new Map<string, number>();
/**
 * A slot's record heard again unchanged: when, and at what server time. Kept
 * beside the slot, not in it, so a re-send that changes nothing on screen
 * re-renders nothing.
 */
let heardAgain = new WeakMap<JobSlot, { at: number; heardAt: number }>();
const listeners = new Set<() => void>();
let sweepTimer: ReturnType<typeof setInterval> | null = null;

/**
 * Keep the sweep running while anything is held that it lets go of: a job, or
 * what a read or a removal left behind (a job may have none), and stop it once
 * nothing is.
 */
function scheduleSweep(): void {
  const held = jobs.size || removedAt.size || lastReadFrom.size || pastCall.size || settledUnseen.size || readSeen.size;
  if (held && !sweepTimer) sweepTimer = setInterval(() => sweepJobProgress(), SWEEP_EVERY_MS);
  if (!held && sweepTimer) {
    clearInterval(sweepTimer);
    sweepTimer = null;
  }
}

function changed(): void {
  scheduleSweep();
  for (const listener of [...listeners]) listener();
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function callKey(threadId: string, toolCallId: string): string {
  return `${threadId}\n${toolCallId}`;
}

function unindex(job: JobProgress): void {
  if (!job.threadId || !job.toolCallId) return;
  const key = callKey(job.threadId, job.toolCallId);
  const lanes = byToolCall.get(key);
  const lane = job.agent ?? LANE_UNKNOWN;
  if (lanes?.get(lane) !== job.commandId) return;
  lanes.delete(lane);
  if (!lanes.size) byToolCall.delete(key);
}

/** Keep a job, indexed by its call. */
function put(job: JobProgress): void {
  const prev = jobs.get(job.commandId);
  if (prev && (prev.threadId !== job.threadId || prev.toolCallId !== job.toolCallId || prev.agent !== job.agent)) unindex(prev);
  jobs.set(job.commandId, job);
  if (!job.threadId || !job.toolCallId) return;
  const key = callKey(job.threadId, job.toolCallId);
  const lanes = byToolCall.get(key) ?? new Map<string, string>();
  const lane = job.agent ?? LANE_UNKNOWN;
  const holder = lanes.get(lane);
  // A job whose call returned leaves the call to a later call that reused its
  // id, and so does one that ended: its end is no claim to a call another
  // job holds, whichever word of the end came first.
  if (holder && holder !== job.commandId && (job.ended || pastCall.has(job.commandId))) return;
  lanes.set(lane, job.commandId);
  byToolCall.set(key, lanes);
}

/** The job of a call: its own lane's, else one whose lane is unknown, never another lane's. */
function commandOfCall({ threadId, agent, toolCallId }: ToolCallRef): string | undefined {
  if (!threadId || !toolCallId) return undefined;
  const lanes = byToolCall.get(callKey(threadId, toolCallId));
  return lanes?.get(agent) ?? lanes?.get(LANE_UNKNOWN);
}

/** When a slot was last heard, its record re-sent unchanged included. */
export function slotHeardAt(slot: JobSlot): number {
  return heardAgain.get(slot)?.heardAt ?? slot.heardAt;
}

function slotAt(slot: JobSlot): number {
  return heardAgain.get(slot)?.at ?? slot.at;
}

/** Whether a record says nothing its slot does not already show. */
function sameRecord(slot: JobSlot, record: ProgressRecord): boolean {
  const held = slot.record;
  return held.label === record.label && held.done === record.done && held.total === record.total
    && held.percent === record.percent && held.message === record.message && held.state === record.state
    && (record.data === undefined || record.data === slot.data || JSON.stringify(record.data) === JSON.stringify(slot.data));
}

function sameData(a: ProgressData | undefined, b: ProgressData | undefined): boolean {
  return a === b || JSON.stringify(a) === JSON.stringify(b);
}

/** A record as a slot keeps it, its `data` in the slot's own `data`. */
function withoutData(record: ProgressRecord): ProgressRecord {
  if (record.data === undefined) return record;
  const { data: _data, ...rest } = record;
  return rest;
}

/**
 * Past the cap, the slot that ended first makes room, as on the server (its
 * `admit`); with none ended, the newest is dropped.
 */
function capped(slots: JobSlot[]): JobSlot[] {
  while (slots.length > SLOTS_MAX) {
    let ended = -1;
    slots.forEach((slot, i) => {
      if (slotEnded(slot.record) && (ended < 0 || slotAt(slot) < slotAt(slots[ended]))) ended = i;
    });
    if (ended < 0) return slots.slice(0, SLOTS_MAX);
    slots.splice(ended, 1);
  }
  return slots;
}

/**
 * `held` with `incoming` laid over it, each record replacing its slot unless
 * the server wrote the slot's held one at the same time or later, or removed
 * the slot after the record (`removed`). A record at the removal's own time is
 * the slot opened again by the event that removed it, which removes first.
 * A record sent again unchanged keeps its slot and only moves when it was
 * heard, unless the slot had gone quiet, which it then draws live again. New
 * slots go after the held ones, or, for a read that set out at `readFrom` (which
 * lists every slot in the order it first appeared), the read's slots go first
 * in its order and the ones only the feed brought after them. A held slot
 * the read leaves out that the page heard before the read set out was in the
 * server's snapshot before it, so the server has removed it since, a frame
 * saying so lost, and it goes. The same array when nothing moved.
 */
function laidOver(
  held: readonly JobSlot[],
  incoming: readonly TimedRecord[],
  now: number,
  readFrom: number | null,
  removed: ReadonlyMap<string, Removal> | undefined,
  seen: ReadSeen | undefined,
): readonly JobSlot[] {
  const inOrder = readFrom !== null;
  const byKey = new Map(held.map((slot) => [slot.key, slot]));
  const keys = new Set<string>(inOrder ? [] : byKey.keys());
  for (const { record, at, ageMs } of incoming) {
    const key = slotKey(record);
    if (at < (removed?.get(key)?.at ?? -Infinity)) continue;
    if (!inOrder && seen && at <= seen.at && !seen.keys.has(key)) continue;
    const prev = byKey.get(key);
    const heardAt = now - ageMs;
    keys.add(key);
    // The same record at the same time, with the data the held one lacks: the
    // feed left it out and a read, or the feed's later send of what it held
    // back, carries it. A read's record is the slot's whole, so its data,
    // even absent, is the slot's.
    if (prev && at === slotAt(prev) && (inOrder ? !sameData(record.data, prev.data) : record.data && !sameData(record.data, prev.data))) {
      const filled = { ...prev, data: record.data };
      const again = heardAgain.get(prev);
      if (again) heardAgain.set(filled, again);
      byKey.set(key, filled);
      continue;
    }
    if (prev && at <= slotAt(prev)) continue;
    if (prev && sameRecord(prev, record) && (!inOrder || sameData(record.data, prev.data))) {
      const heard = Math.max(heardAt, slotHeardAt(prev));
      // Drawn again only when that takes it out of quiet.
      if (!isStale(slotHeardAt(prev), prev.record, now) || isStale(heard, prev.record, now)) {
        heardAgain.set(prev, { at, heardAt: heard });
        continue;
      }
    }
    // A live record without data keeps the slot's last, which the server held
    // back or left out as unchanged; a read's record is the slot's whole.
    const data = inOrder ? record.data : (record.data ?? prev?.data);
    byKey.set(key, { key, record: withoutData(record), data, gen: prev?.gen ?? nextGen++, at, heardAt });
  }
  for (const [key, slot] of byKey) {
    if (inOrder && !keys.has(key) && slotHeardAt(slot) < readFrom) continue;
    keys.add(key);
  }
  const next = capped([...keys].flatMap((key) => byKey.get(key) ?? []));
  return next.length === held.length && next.every((slot, i) => slot === held[i]) ? held : next;
}

/** Whether any record is newer than its slot's held one, or fills a slot not held. */
function newerThan(held: readonly JobSlot[], incoming: readonly TimedRecord[]): boolean {
  const byKey = new Map(held.map((slot) => [slot.key, slot]));
  return incoming.some(({ record, at }) => {
    const slot = byKey.get(slotKey(record));
    return !slot || at > slotAt(slot);
  });
}

/**
 * `held` without the slots the server dropped at `at`, so before records are
 * laid over it and the cap counts what is left. A slot written later than the
 * removal stays: a newer record or read put it back. One written at the
 * removal's time is the slot opened again by the same event (every record of
 * one write has its time), which a read that landed first already drew: it
 * stays in the place the read gave it, the server's, when the event carries
 * that record too, and goes otherwise, so the event's own record makes it
 * afresh. The same array when none goes.
 */
function withoutRemoved(
  held: readonly JobSlot[],
  removed: readonly SlotName[],
  at: number,
  incoming: readonly TimedRecord[],
): readonly JobSlot[] {
  if (!removed.length) return held;
  const gone = new Set(removed.map(slotKey));
  const reopened = new Set(incoming.filter((r) => r.at === at).map((r) => slotKey(r.record)));
  const kept = held.filter((slot) => !gone.has(slot.key) || slotAt(slot) > at || (slotAt(slot) === at && reopened.has(slot.key)));
  return kept.length === held.length ? held : kept;
}

/** Let go of a job's removals heard before `before`. */
function forgetRemovals(commandId: string, held: Map<string, Removal>, before: number): void {
  for (const [key, removal] of held) if (removal.heardAt < before) held.delete(key);
  if (!held.size) removedAt.delete(commandId);
}

/**
 * Note when the server removed each of a job's slots, kept at the latest, and
 * let go of the job's removals heard more than `READ_LATE_MS` ago.
 */
function noteRemoved(commandId: string, removed: readonly SlotName[], at: number, now: number): void {
  if (!removed.length) return;
  const held = removedAt.get(commandId) ?? new Map<string, Removal>();
  forgetRemovals(commandId, held, now - READ_LATE_MS);
  for (const name of removed) {
    const key = slotKey(name);
    held.set(key, { at: Math.max(at, held.get(key)?.at ?? at), heardAt: now });
  }
  removedAt.set(commandId, held);
}

/** Let go of a thread's removals heard before `from`, which no read laid over the store set out before. */
function forgetRemovedBefore(threadId: string, from: number): void {
  for (const [commandId, held] of removedAt) {
    if (jobs.get(commandId)?.threadId === threadId) forgetRemovals(commandId, held, from);
  }
}

/**
 * Lay records over a job; whether it changed. A live record (`readFrom`
 * null; else the read's, which set out then) newer than what a job only a
 * read ended holds reopens it, an unchanged one sent again included: the
 * server sends one only while it follows the job.
 */
function write(
  ref: JobRef,
  incoming: readonly TimedRecord[],
  now: number,
  readFrom: number | null,
  removed: readonly SlotName[] = [],
  removedAtTime = 0,
): boolean {
  const prev = jobs.get(ref.commandId);
  if (!prev && settledUnseen.has(ref.commandId)) return false;
  const reopens = !!prev?.ended && readFrom === null && readEnded.has(ref.commandId) && newerThan(prev.slots, incoming);
  if (prev?.ended && !reopens) return false;
  noteRemoved(ref.commandId, removed, removedAtTime, now);
  scheduleSweep();
  const held = withoutRemoved(prev?.slots ?? NO_SLOTS, removed, removedAtTime, incoming);
  const slots = laidOver(held, incoming, now, readFrom, removedAt.get(ref.commandId), readSeen.get(ref.commandId));
  const toolCallId = ref.toolCallId ?? prev?.toolCallId;
  const threadId = ref.threadId ?? prev?.threadId;
  const agent = ref.agent ?? prev?.agent;
  if (prev && !prev.ended) heardOf.set(ref.commandId, now);
  const same = !!prev && slots === prev.slots && toolCallId === prev.toolCallId && threadId === prev.threadId && agent === prev.agent;
  if (!reopens && (prev ? same : !slots.length)) return false;
  readEnded.delete(ref.commandId);
  heardOf.set(ref.commandId, now);
  put({ commandId: ref.commandId, toolCallId, threadId, agent, slots, ended: false, updatedAt: now });
  return true;
}

/**
 * Mark a job ended, one never seen included; whether that changed it. An end
 * a read made alone (`byRead`) stays open to a newer live record; any other
 * end, coming to a job a read ended, makes that end final.
 */
function end(commandId: string, now: number, byRead = false): boolean {
  const prev = jobs.get(commandId);
  if (prev?.ended) {
    if (!byRead) readEnded.delete(commandId);
    return false;
  }
  put({ ...(prev ?? { commandId }), slots: prev?.slots ?? NO_SLOTS, ended: true, updatedAt: now });
  if (byRead) readEnded.add(commandId);
  else pastCall.delete(commandId);
  return true;
}

/**
 * Records the feed just carried, published at the server's `at` (epoch
 * seconds), and the slots the server dropped from the job to make room, which
 * go before the records are laid over so a new slot finds its room.
 */
export function applyLiveProgress(
  ref: JobRef,
  records: readonly ProgressRecord[],
  at: number,
  now = Date.now(),
  removed: readonly SlotName[] = [],
): void {
  applyLiveRecords(ref, records.map((record) => ({ record, at, ageMs: 0 })), at, now, removed);
}

/**
 * As `applyLiveProgress`, each record at its own server time: a record sent
 * only for the data an earlier event held back carries that event's time, and
 * its age since, so it fills the data in without taking the slot as heard
 * from now.
 */
export function applyLiveRecords(
  ref: JobRef,
  records: readonly TimedRecord[],
  at: number,
  now = Date.now(),
  removed: readonly SlotName[] = [],
): void {
  if (write(ref, records, now, null, removed, at)) changed();
}

/** The job ended. */
export function endJob(commandId: string, now = Date.now()): void {
  if (end(commandId, now)) changed();
}

/**
 * A call's result: its job ended with it, unless the job goes on past the
 * call, which the artifact says by naming the command: handed off to the
 * background by the main agent, or set aside (`set_aside`) by a subagent
 * that went to read a message. Either keeps the job under the call that
 * started it, and marks its call as returned, so a later result under the
 * same id (a later turn's call reusing it) leaves the job running.
 */
export function syncToolCallResult(call: ToolCallRef, artifact: Readonly<Record<string, unknown>> | undefined): void {
  const commandId = commandOfCall(call);
  if (artifact?.command_id || artifact?.set_aside === true) {
    const own = typeof artifact.command_id === 'string' && artifact.command_id ? artifact.command_id : commandId;
    if (own && !jobs.get(own)?.ended) {
      pastCall.set(own, Date.now());
      scheduleSweep();
    }
    return;
  }
  if (commandId && !pastCall.has(commandId)) endJob(commandId);
}

/** The commands' rows that say how a command stands. */
export type CommandProgressRow = Pick<CommandRun, 'command_id' | 'status'>;

/**
 * A commands read, or the row a stop answered with: a job the store holds
 * whose command no longer runs has ended, and one still running was heard of.
 * A command the store never drew is not drawn now: a listing names every
 * command that ever ended in the thread. One settled is only marked for a
 * while (`settledUnseen`), so a read or frame already under way cannot draw it
 * running. Only a handed-off command has a row,
 * so one still running is past its call, which a page loaded after the
 * hand-off learns only here.
 */
export function syncThreadCommands(rows: readonly CommandProgressRow[], now = Date.now()): void {
  let moved = false;
  for (const row of rows) {
    const job = jobs.get(row.command_id);
    if (row.status !== 'running') pastCall.delete(row.command_id);
    else if (!job?.ended) pastCall.set(row.command_id, now);
    if (!job) {
      if (row.status !== 'running') settledUnseen.set(row.command_id, now);
      continue;
    }
    if (row.status !== 'running') {
      if (end(row.command_id, now)) moved = true;
    } else if (!job.ended) heardOf.set(row.command_id, now);
  }
  if (moved) changed();
  else scheduleSweep();
}

/**
 * The thread's progress read, which set out at `readStartedAt`: every job the
 * server follows in it, in its call or handed off, with its snapshot. A job
 * of the thread it leaves out has ended, unless the page heard of the job
 * after the read set out, which the read could not have seen. Such an end
 * is the read's alone, so a live record newer than it reopens the job: a read
 * that missed a running job would otherwise silence it until it ends. Only a
 * read that answered comes here; a failed one says nothing of what ended.
 *
 * A read that set out before the thread's last one laid over the store says
 * less than that one did, and could put back a slot it dropped, so it is not
 * laid over; nor is one that answered `READ_LATE_MS` after it set out. Every
 * read laid over from then on set out after the removals heard before this
 * one, so the server had made them when it read, and they are let go.
 */
export function syncThreadProgress(threadId: string, read: readonly ReadJob[], readStartedAt: number, now = Date.now()): void {
  if (now - readStartedAt > READ_LATE_MS || readStartedAt < (lastReadFrom.get(threadId) ?? -Infinity)) return;
  lastReadFrom.set(threadId, readStartedAt);
  let moved = false;
  for (const job of read) {
    const ref = { commandId: job.commandId, toolCallId: job.toolCallId, threadId, agent: job.agent };
    if (write(ref, job.records, now, readStartedAt)) moved = true;
    if (job.records.length) {
      const at = Math.max(...job.records.map((r) => r.at));
      readSeen.set(job.commandId, { at, keys: new Set(job.records.map((r) => slotKey(r.record))), heardAt: now });
    }
  }
  const listed = new Set(read.map((job) => job.commandId));
  for (const job of [...jobs.values()]) {
    if (job.threadId !== threadId || job.ended || listed.has(job.commandId)) continue;
    if ((heardOf.get(job.commandId) ?? job.updatedAt) >= readStartedAt) continue;
    if (end(job.commandId, now, true)) moved = true;
  }
  forgetRemovedBefore(threadId, readStartedAt);
  if (moved) changed();
  else scheduleSweep();
}

/** Forget every ended job `FORGET_AFTER_MS` after its end, and every running one that long after the page last heard of it. */
export function sweepJobProgress(now = Date.now()): void {
  let dropped = false;
  for (const [commandId, job] of jobs) {
    const last = job.ended ? job.updatedAt : (heardOf.get(commandId) ?? job.updatedAt);
    if (now - last < FORGET_AFTER_MS) continue;
    unindex(job);
    jobs.delete(commandId);
    heardOf.delete(commandId);
    readEnded.delete(commandId);
    pastCall.delete(commandId);
    removedAt.delete(commandId);
    readSeen.delete(commandId);
    dropped = true;
  }
  // A read that set out before one of these is late by now, and not laid over anyway.
  for (const [commandId, held] of removedAt) forgetRemovals(commandId, held, now - READ_LATE_MS);
  for (const [threadId, from] of lastReadFrom) if (now - from > READ_LATE_MS) lastReadFrom.delete(threadId);
  for (const [commandId, heard] of settledUnseen) if (now - heard > READ_LATE_MS) settledUnseen.delete(commandId);
  for (const [commandId, seen] of readSeen) if (now - seen.heardAt > READ_LATE_MS) readSeen.delete(commandId);
  for (const [commandId, markedAt] of pastCall) {
    if (!jobs.has(commandId) && now - markedAt >= FORGET_AFTER_MS) pastCall.delete(commandId);
  }
  if (dropped) changed();
  else scheduleSweep();
}

/** Forget everything: sign-out, an account switch, a test. */
export function resetJobProgress(): void {
  jobs = new Map();
  byToolCall = new Map();
  heardOf = new Map();
  readEnded = new Set();
  pastCall = new Map();
  removedAt = new Map();
  lastReadFrom = new Map();
  readSeen = new Map();
  settledUnseen = new Map();
  heardAgain = new WeakMap();
  changed();
}

registerAuthReset(resetJobProgress);

/** How many of a job's slot removals the store keeps. */
export function __removalsHeldForTests(commandId: string): number {
  return removedAt.get(commandId)?.size ?? 0;
}

/** What the store keeps beside its jobs: threads' last reads, jobs' removals, calls' returned marks, commands settled unseen. */
export function __keptBesideJobsForTests(): { reads: number; removals: number; pastCalls: number; settled: number } {
  return { reads: lastReadFrom.size, removals: removedAt.size, pastCalls: pastCall.size, settled: settledUnseen.size };
}

export function getJobProgress(commandId: string | null | undefined): JobProgress | undefined {
  return commandId ? jobs.get(commandId) : undefined;
}

export function getToolCallProgress(call: ToolCallRef): JobProgress | undefined {
  return getJobProgress(commandOfCall(call));
}

/**
 * A running job's one percent worth showing on its own (the tray chip's), as
 * a whole number: its first running slot that knows how far along it is.
 * Null for a job with none, or one that ended.
 */
export function jobPercent(job: JobProgress | undefined): number | null {
  if (!job || job.ended) return null;
  for (const slot of job.slots) {
    if (slotEnded(slot.record)) continue;
    const whole = wholePercent(slot.record);
    if (whole !== null) return whole;
  }
  return null;
}

/** A job's progress by its command id: what a pack's panel tab reads. */
export function useJobProgress(commandId: string | null | undefined): JobProgress | undefined {
  return useSyncExternalStore(subscribe, () => getJobProgress(commandId));
}

/** The progress of the job a tool call started, before and after it is handed off. */
export function useToolCallProgress(call: ToolCallRef): JobProgress | undefined {
  return useSyncExternalStore(subscribe, () => getToolCallProgress(call));
}

/** `jobPercent` of one command, which re-renders only when the whole percent moves. */
export function useJobPercent(commandId: string | null | undefined): number | null {
  return useSyncExternalStore(subscribe, () => jobPercent(getJobProgress(commandId)));
}
