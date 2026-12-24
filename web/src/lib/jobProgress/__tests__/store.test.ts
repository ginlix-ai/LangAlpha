// @vitest-environment node
/**
 * The job progress store: records lay over their slots, a record without
 * `data` keeps the slot's last, a record the server wrote earlier never
 * replaces a later one, a read draws its slots in the server's order, an
 * ended job stays ended, and a job is forgotten a while after it went quiet.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { applyCommandProgressFrame } from '../events';
import { STALE_AFTER_MS, type ProgressRecord, type TimedRecord } from '../records';
import {
  __keptBesideJobsForTests,
  __removalsHeldForTests,
  applyLiveProgress,
  endJob,
  FORGET_AFTER_MS,
  getJobProgress,
  getToolCallProgress,
  jobPercent,
  READ_LATE_MS,
  resetJobProgress,
  slotHeardAt,
  sweepJobProgress,
  syncThreadCommands,
  syncThreadProgress,
  syncToolCallResult,
  type ToolCallRef,
} from '../store';

const T0 = 1_900_000_000_000;
/** The server's clock, in epoch seconds. */
const S0 = 1_900_000_000;
const JOB = { commandId: 'bg-aaaaaaaaaaaa', toolCallId: 'call_1', threadId: 't1', agent: 'main' };
/** A call in thread `t1`'s main lane. */
const call = (toolCallId: string, over: Partial<ToolCallRef> = {}): ToolCallRef => ({ threadId: 't1', agent: 'main', toolCallId, ...over });

afterEach(() => resetJobProgress());

const rec = (over: Partial<ProgressRecord>): ProgressRecord => ({ kind: 'progress', id: '', ...over });
const snap = (over: Partial<ProgressRecord>, at: number, ageS = 0): TimedRecord => ({ record: rec(over), at, ageMs: ageS * 1000 });
const slots = (commandId = JOB.commandId) => getJobProgress(commandId)?.slots.map((slot) => slot.record) ?? [];

describe('a live record', () => {
  it('replaces its slot whole and keeps the order slots were first seen in', () => {
    applyLiveProgress(JOB, [rec({ id: 'dl', label: 'Download', done: 3, total: 20, message: 'AAPL' })], S0, T0);
    applyLiveProgress(JOB, [rec({ kind: 'p.chart', id: 'bt', percent: 40 }), rec({ id: 'dl', done: 4, total: 20 })], S0 + 1, T0 + 1000);
    expect(slots()).toEqual([
      { kind: 'progress', id: 'dl', done: 4, total: 20 },
      { kind: 'p.chart', id: 'bt', percent: 40 },
    ]);
    expect(getJobProgress(JOB.commandId)?.slots.map((slot) => slot.heardAt)).toEqual([T0 + 1000, T0 + 1000]);
  });

  it("keeps the slot's last data when a record comes without one", () => {
    applyLiveProgress(JOB, [rec({ kind: 'p.chart', id: 'bt', percent: 10, data: { series: [1, 2] } })], S0, T0);
    applyLiveProgress(JOB, [rec({ kind: 'p.chart', id: 'bt', percent: 20 })], S0 + 1, T0 + 1000);
    const [slot] = getJobProgress(JOB.commandId)!.slots;
    expect(slot.record.percent).toBe(20);
    expect(slot.data).toEqual({ series: [1, 2] });
    applyLiveProgress(JOB, [rec({ kind: 'p.chart', id: 'bt', percent: 30, data: { series: [3] } })], S0 + 2, T0 + 2000);
    expect(getJobProgress(JOB.commandId)!.slots[0].data).toEqual({ series: [3] });
  });

  it('is indexed by its tool call, and an unchanged write keeps the job as it was', () => {
    applyLiveProgress(JOB, [rec({ message: 'one' })], S0, T0);
    const job = getToolCallProgress(call('call_1'));
    expect(job?.commandId).toBe(JOB.commandId);
    applyLiveProgress(JOB, [], S0 + 1, T0 + 1000);
    expect(getToolCallProgress(call('call_1'))).toBe(job);
  });
});

describe("the thread's progress read", () => {
  it('lands only where the server wrote it later, a live record it trails included', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', done: 9 })], S0 + 10, T0);
    // The read answers after the live record, with what the server held before it.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a', done: 5 }, S0 + 8, 2)] }], T0 - 500, T0 + 500);
    expect(slots()).toEqual([rec({ id: 'a', done: 9 })]);
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a', done: 12 }, S0 + 11)] }], T0 + 1000, T0 + 1500);
    expect(slots()).toEqual([rec({ id: 'a', done: 12 })]);
  });

  it("dates each slot's staleness by its own age, not the job's newest", () => {
    syncThreadProgress('t1', [{
      commandId: JOB.commandId,
      toolCallId: 'call_1',
      records: [snap({ id: 'quiet' }, S0, 600), snap({ id: 'busy' }, S0 + 600, 0.5)],
    }], T0, T0);
    expect(getToolCallProgress(call('call_1'))?.slots.map((slot) => slot.heardAt)).toEqual([T0 - 600_000, T0 - 500]);
  });

  it("draws the slots in the server's order, after a live record came first, and the ones only the feed brought after them", () => {
    applyLiveProgress(JOB, [rec({ id: 'train', percent: 5 })], S0 + 5, T0);
    applyLiveProgress(JOB, [rec({ id: 'live-only' })], S0 + 6, T0);
    syncThreadProgress('t1', [{
      commandId: JOB.commandId,
      records: [snap({ id: 'download', done: 3 }, S0 + 4), snap({ id: 'train', percent: 4 }, S0 + 4)],
    }], T0, T0 + 100);
    expect(slots().map((record) => [record.id, record.done ?? record.percent])).toEqual([
      ['download', 3], ['train', 5], ['live-only', undefined],
    ]);
  });

  it('ends a job of the thread it no longer lists, unless the page heard of the job after the read set out', () => {
    applyLiveProgress({ ...JOB, commandId: 'bg-gone' }, [rec({ done: 1 })], S0, T0);
    applyLiveProgress({ ...JOB, commandId: 'bg-late' }, [rec({ done: 1 })], S0, T0 + 2000);
    applyLiveProgress({ commandId: 'bg-elsewhere', threadId: 't2' }, [rec({ done: 1 })], S0, T0);
    syncThreadProgress('t1', [], T0 + 1000, T0 + 3000);
    expect(getJobProgress('bg-gone')?.ended).toBe(true);
    expect(getJobProgress('bg-late')?.ended).toBe(false);
    expect(getJobProgress('bg-elsewhere')?.ended).toBe(false);
  });
});

describe('the end of a job', () => {
  it('stays: nothing later reopens it, a late read included', () => {
    applyLiveProgress(JOB, [rec({ done: 1, total: 2 })], S0, T0);
    endJob(JOB.commandId, T0 + 1000);
    applyLiveProgress(JOB, [rec({ done: 2, total: 2 })], S0 + 2, T0 + 2000);
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ done: 2, total: 2 }, S0 + 3)] }], T0 + 2500, T0 + 3000);
    const job = getJobProgress(JOB.commandId)!;
    expect(job.ended).toBe(true);
    expect(job.slots[0].record.done).toBe(1);
  });

  it('is kept for a job never seen, so a read that set out before it cannot open it', () => {
    endJob('bg-bbbbbbbbbbbb', T0);
    syncThreadProgress('t1', [{ commandId: 'bg-bbbbbbbbbbbb', records: [snap({ done: 1 }, S0)] }], T0 - 1000, T0 + 1000);
    expect(getJobProgress('bg-bbbbbbbbbbbb')).toMatchObject({ ended: true, slots: [] });
  });

  it("comes with its call's result, unless the result handed the job off", () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    applyLiveProgress({ ...JOB, commandId: 'bg-moved', toolCallId: 'call_2' }, [rec({ done: 1 })], S0, T0);
    syncToolCallResult(call('call_1'), undefined);
    syncToolCallResult(call('call_2'), { command_id: 'bg-moved' });
    expect(getJobProgress(JOB.commandId)?.ended).toBe(true);
    expect(getJobProgress('bg-moved')?.ended).toBe(false);
  });

  it('comes with a commands read or a stop that finds the command no longer running', () => {
    applyLiveProgress({ commandId: 'bg-run' }, [rec({ done: 1 })], S0, T0);
    applyLiveProgress({ commandId: 'bg-old' }, [rec({ done: 1 })], S0, T0);
    syncThreadCommands([{ command_id: 'bg-run', status: 'running' }, { command_id: 'bg-old', status: 'completed' }], T0 + 1000);
    expect(getJobProgress('bg-run')?.ended).toBe(false);
    expect(getJobProgress('bg-old')?.ended).toBe(true);
  });
});

describe("a job's percent", () => {
  it('is whole and floored, never one short of what it says', () => {
    applyLiveProgress(JOB, [rec({ done: 29, total: 100 })], S0, T0);
    expect(jobPercent(getJobProgress(JOB.commandId))).toBe(29);
    applyLiveProgress(JOB, [rec({ done: 0.29, total: 1 })], S0 + 1, T0);
    expect(jobPercent(getJobProgress(JOB.commandId))).toBe(29);
    applyLiveProgress(JOB, [rec({ done: 999, total: 1000 })], S0 + 2, T0);
    expect(jobPercent(getJobProgress(JOB.commandId))).toBe(99);
  });

  it('is its first running slot that knows it, and none once it ended', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', state: 'done', done: 5, total: 5 }), rec({ id: 'b', message: 'x' }), rec({ id: 'c', done: 1, total: 3 })], S0, T0);
    expect(jobPercent(getJobProgress(JOB.commandId))).toBe(33);
    endJob(JOB.commandId);
    expect(jobPercent(getJobProgress(JOB.commandId))).toBeNull();
  });
});

describe('forgetting', () => {
  it('drops a job fifteen minutes after its last update', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    sweepJobProgress(T0 + FORGET_AFTER_MS - 1);
    expect(getJobProgress(JOB.commandId)).toBeDefined();
    sweepJobProgress(T0 + FORGET_AFTER_MS);
    expect(getJobProgress(JOB.commandId)).toBeUndefined();
    expect(getToolCallProgress(call('call_1'))).toBeUndefined();
  });

  it('drops everything on reset', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    resetJobProgress();
    expect(getToolCallProgress(call('call_1'))).toBeUndefined();
  });
});

describe('a call', () => {
  const BASH_0 = 'functions.Bash:0';

  it('is named by its thread and lane, as call ids repeat across both', () => {
    applyLiveProgress({ commandId: 'bg-main', threadId: 't1', agent: 'main', toolCallId: BASH_0 }, [rec({ done: 1 })], S0, T0);
    applyLiveProgress({ commandId: 'bg-other', threadId: 't2', agent: 'main', toolCallId: BASH_0 }, [rec({ done: 2 })], S0, T0);
    applyLiveProgress({ commandId: 'bg-sub', threadId: 't1', agent: 'task:abc', toolCallId: BASH_0 }, [rec({ done: 3 })], S0, T0);
    expect(getToolCallProgress(call(BASH_0))?.commandId).toBe('bg-main');
    expect(getToolCallProgress(call(BASH_0, { threadId: 't2' }))?.commandId).toBe('bg-other');
    expect(getToolCallProgress(call(BASH_0, { agent: 'task:abc' }))?.commandId).toBe('bg-sub');
    // A lane with no job of the call draws none, never another named lane's.
    expect(getToolCallProgress(call(BASH_0, { agent: 'task:other' }))).toBeUndefined();
    expect(getToolCallProgress(call(BASH_0, { threadId: null }))).toBeUndefined();
    // A result ends only its own thread's and lane's job.
    syncToolCallResult(call(BASH_0, { threadId: 't2' }), undefined);
    syncToolCallResult(call(BASH_0, { agent: 'task:abc' }), undefined);
    expect([getJobProgress('bg-main')?.ended, getJobProgress('bg-other')?.ended, getJobProgress('bg-sub')?.ended])
      .toEqual([false, true, true]);
  });

  it("handed off, is never ended by a later turn's call that reuses its id", () => {
    // Turn one: the call goes to the background, and its job writes progress.
    syncToolCallResult(call(BASH_0), { command_id: 'bg-first' });
    applyLiveProgress({ commandId: 'bg-first', threadId: 't1', agent: 'main', toolCallId: BASH_0 }, [rec({ done: 1 })], S0, T0);
    // Turn two: a short call under the same id returns before showing any progress.
    syncToolCallResult(call(BASH_0), undefined);
    expect(getJobProgress('bg-first')?.ended).toBe(false);
    applyLiveProgress({ commandId: 'bg-first', threadId: 't1', agent: 'main', toolCallId: BASH_0 }, [rec({ done: 2 })], S0 + 1, T0 + 1000);
    expect(slots('bg-first')).toEqual([rec({ done: 2 })]);
    // Its own end still ends it.
    syncThreadCommands([{ command_id: 'bg-first', status: 'completed' }], T0 + 2000);
    expect(getJobProgress('bg-first')?.ended).toBe(true);
  });

  it("handed off, never takes back its call from a later turn's call that reuses its id", () => {
    const first = { commandId: 'bg-first', threadId: 't1', agent: 'main', toolCallId: BASH_0 };
    const second = { ...first, commandId: 'bg-second' };
    applyLiveProgress(first, [rec({ done: 1 })], S0, T0);
    syncToolCallResult(call(BASH_0), { command_id: 'bg-first' });
    applyLiveProgress(second, [rec({ done: 10 })], S0 + 1, T0 + 1000);
    applyLiveProgress(first, [rec({ done: 2 })], S0 + 2, T0 + 2000);
    expect(getToolCallProgress(call(BASH_0))?.commandId).toBe('bg-second');
    // The later call's result ends its own job, not the one handed off.
    syncToolCallResult(call(BASH_0), undefined);
    expect([getJobProgress('bg-first')?.ended, getJobProgress('bg-second')?.ended]).toEqual([false, true]);
    applyLiveProgress(first, [rec({ done: 3 })], S0 + 3, T0 + 3000);
    expect(getToolCallProgress(call(BASH_0))?.commandId).toBe('bg-second');
  });

  it("handed off, its end in a commands read never takes its call back from a later turn's job", () => {
    const first = { commandId: 'bg-first', threadId: 't1', agent: 'main', toolCallId: BASH_0 };
    const second = { ...first, commandId: 'bg-second' };
    applyLiveProgress(first, [rec({ done: 1 })], S0, T0);
    syncToolCallResult(call(BASH_0), { command_id: 'bg-first' });
    applyLiveProgress(second, [rec({ done: 10 })], S0 + 1, T0 + 1000);
    syncThreadCommands([{ command_id: 'bg-first', status: 'completed' }], T0 + 2000);
    expect(getJobProgress('bg-first')?.ended).toBe(true);
    expect(getToolCallProgress(call(BASH_0))?.commandId).toBe('bg-second');
    // The later call's result ends its own job.
    syncToolCallResult(call(BASH_0), undefined);
    expect(getJobProgress('bg-second')?.ended).toBe(true);
  });

  it('handed off before the page loaded, is kept from a reused id by the commands read', () => {
    syncThreadProgress('t1', [{ commandId: 'bg-first', toolCallId: BASH_0, agent: 'main', records: [snap({ done: 1 }, S0)] }], T0, T0);
    syncThreadCommands([{ command_id: 'bg-first', status: 'running' }], T0);
    syncToolCallResult(call(BASH_0), undefined);
    expect(getJobProgress('bg-first')?.ended).toBe(false);
  });

  it('set aside by a subagent, is kept from a reused id on its lane', () => {
    const sub = call(BASH_0, { agent: 'task:abc' });
    applyLiveProgress({ commandId: 'bg-sub', threadId: 't1', agent: 'task:abc', toolCallId: BASH_0 }, [rec({ done: 1 })], S0, T0);
    syncToolCallResult(sub, { command_id: 'bg-sub', set_aside: true });
    syncToolCallResult(sub, undefined);
    expect(getJobProgress('bg-sub')?.ended).toBe(false);
  });

  it("of a read is kept on the lane the read names, so another lane's call of the same id never draws or ends it", () => {
    syncThreadProgress('t1', [{ commandId: 'bg-sub', toolCallId: BASH_0, agent: 'task:abc', records: [snap({ done: 1 }, S0)] }], T0, T0);
    expect(getToolCallProgress(call(BASH_0, { agent: 'task:abc' }))?.commandId).toBe('bg-sub');
    expect(getToolCallProgress(call(BASH_0))).toBeUndefined();
    // The main lane's call of the same id ends with its result; the subagent's job does not.
    syncToolCallResult(call(BASH_0), undefined);
    expect(getJobProgress('bg-sub')?.ended).toBe(false);
  });

  it("of a read that names no lane is found from any lane until a live record names it", () => {
    syncThreadProgress('t1', [{ commandId: 'bg-sub', toolCallId: 'call_s', records: [snap({ done: 1 }, S0)] }], T0, T0);
    expect(getToolCallProgress(call('call_s', { agent: 'task:abc' }))?.commandId).toBe('bg-sub');
    applyLiveProgress({ commandId: 'bg-sub', threadId: 't1', agent: 'task:abc', toolCallId: 'call_s' }, [rec({ done: 2 })], S0 + 1, T0);
    expect(getToolCallProgress(call('call_s', { agent: 'task:abc' }))?.commandId).toBe('bg-sub');
    expect(getToolCallProgress(call('call_s'))).toBeUndefined();
  });

  it("set aside by a subagent stays its job's, which goes on", () => {
    const sub = call('sub_call', { agent: 'task:abc' });
    applyLiveProgress({ commandId: 'bg-aside', threadId: 't1', agent: 'task:abc', toolCallId: 'sub_call' }, [rec({ done: 1 })], S0, T0);
    syncToolCallResult(sub, { command_id: 'bg-aside', set_aside: true });
    syncToolCallResult(sub, { set_aside: true });
    expect(getToolCallProgress(sub)).toMatchObject({ commandId: 'bg-aside', ended: false });
  });
});

describe('a read that leaves a job out', () => {
  it('ends it until a newer live record reopens it', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    syncThreadProgress('t1', [], T0 + 1000, T0 + 2000);
    expect(getJobProgress(JOB.commandId)?.ended).toBe(true);
    // A record no newer than the one held does not.
    applyLiveProgress(JOB, [rec({ done: 0 })], S0, T0 + 3000);
    expect(getJobProgress(JOB.commandId)?.ended).toBe(true);
    applyLiveProgress(JOB, [rec({ done: 2 })], S0 + 5, T0 + 4000);
    expect(getJobProgress(JOB.commandId)).toMatchObject({ ended: false, slots: [{ record: rec({ done: 2 }) }] });
  });

  it('is reopened by its record sent again unchanged, which the server sends only while it follows the job', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    syncThreadProgress('t1', [], T0 + 1000, T0 + 2000);
    applyLiveProgress(JOB, [rec({ done: 1 })], S0 + 20, T0 + 3000);
    expect(getJobProgress(JOB.commandId)).toMatchObject({ ended: false, slots: [{ record: rec({ done: 1 }) }] });
  });

  it('ends it for good once anything else says it ended', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    syncThreadProgress('t1', [], T0 + 1000, T0 + 2000);
    syncThreadCommands([{ command_id: JOB.commandId, status: 'completed' }], T0 + 2500);
    applyLiveProgress(JOB, [rec({ done: 2 })], S0 + 5, T0 + 3000);
    expect(getJobProgress(JOB.commandId)?.ended).toBe(true);
  });

  it('does not end one the page heard of after it set out, an unchanged record included', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    applyLiveProgress(JOB, [rec({ done: 1 })], S0 + 20, T0 + 2000);
    syncThreadProgress('t1', [], T0 + 1000, T0 + 3000);
    expect(getJobProgress(JOB.commandId)?.ended).toBe(false);
  });
});

describe('a record heard again', () => {
  it('with the same server time keeps the job as it was, so a read redraws nothing', () => {
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a', done: 1 }, S0), snap({ id: 'b', done: 2 }, S0)] }], T0, T0);
    const job = getJobProgress(JOB.commandId);
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a', done: 1 }, S0, 5), snap({ id: 'b', done: 2 }, S0, 5)] }], T0 + 5000, T0 + 5000);
    expect(getJobProgress(JOB.commandId)).toBe(job);
  });

  it('unchanged at a later time moves when it was heard without redrawing, unless it had gone quiet', () => {
    applyLiveProgress(JOB, [rec({ done: 1, data: { n: 1 } })], S0, T0);
    const job = getJobProgress(JOB.commandId)!;
    applyLiveProgress(JOB, [rec({ done: 1 })], S0 + 20, T0 + 20_000);
    applyLiveProgress(JOB, [rec({ done: 1, data: { n: 1 } })], S0 + 40, T0 + 40_000);
    expect(getJobProgress(JOB.commandId)).toBe(job);
    expect(slotHeardAt(job.slots[0])).toBe(T0 + 40_000);
    // An older line the server wrote before the last one heard no longer lands.
    applyLiveProgress(JOB, [rec({ done: 0 })], S0 + 30, T0 + 41_000);
    expect(getJobProgress(JOB.commandId)).toBe(job);
    // Quiet past a minute, the same record draws the slot live again.
    applyLiveProgress(JOB, [rec({ done: 1 })], S0 + 200, T0 + 40_000 + STALE_AFTER_MS + 1);
    const back = getJobProgress(JOB.commandId)!;
    expect(back).not.toBe(job);
    expect(back.slots[0]).toMatchObject({ heardAt: T0 + 40_000 + STALE_AFTER_MS + 1, data: { n: 1 } });
  });
});

describe('a quiet running job', () => {
  it('is kept while a read or a listing still names it, and keeps every slot', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', done: 1 }), rec({ id: 'b', done: 1 })], S0, T0);
    applyLiveProgress({ ...JOB, commandId: 'bg-handed' }, [rec({ done: 1 })], S0, T0);
    const listed = [{ commandId: JOB.commandId, records: [snap({ id: 'a', done: 1 }, S0, 600), snap({ id: 'b', done: 1 }, S0, 600)] }, { commandId: 'bg-handed', records: [] }];
    syncThreadProgress('t1', listed, T0 + 600_000, T0 + 600_000);
    syncThreadCommands([{ command_id: 'bg-handed', status: 'running' }], T0 + 900_000);
    sweepJobProgress(T0 + FORGET_AFTER_MS + 1000);
    expect(slots().map((record) => record.id)).toEqual(['a', 'b']);
    expect(getJobProgress('bg-handed')?.ended).toBe(false);
    sweepJobProgress(T0 + 600_000 + FORGET_AFTER_MS);
    expect(getJobProgress(JOB.commandId)).toBeUndefined();
  });

  it('once ended, is forgotten a while after its end', () => {
    applyLiveProgress(JOB, [rec({ done: 1 })], S0, T0);
    endJob(JOB.commandId, T0 + 600_000);
    sweepJobProgress(T0 + 600_000 + FORGET_AFTER_MS - 1);
    expect(getJobProgress(JOB.commandId)?.ended).toBe(true);
    sweepJobProgress(T0 + 600_000 + FORGET_AFTER_MS);
    expect(getJobProgress(JOB.commandId)).toBeUndefined();
  });
});

describe('a commands read', () => {
  it('leaves alone a command the store never drew', () => {
    syncThreadCommands([{ command_id: 'bg-unseen', status: 'completed' }], T0);
    expect(getJobProgress('bg-unseen')).toBeUndefined();
  });

  it('that settles a command the page never drew keeps a read that set out before it from drawing it running', () => {
    // A reload: the progress read sets out, the listing answers first with
    // the command settled, then the read lands with its running snapshot.
    const settled = { commandId: 'bg-settled', toolCallId: 'call_9', agent: 'main', records: [snap({ done: 1 }, S0)] };
    syncThreadCommands([{ command_id: 'bg-settled', status: 'completed' }], T0 + 100);
    syncThreadProgress('t1', [settled], T0, T0 + 200);
    expect(getToolCallProgress(call('call_9'))).toBeUndefined();
    // Nor does a frame the server sent before the end, heard late.
    applyLiveProgress({ commandId: 'bg-settled', threadId: 't1', agent: 'main', toolCallId: 'call_9' }, [rec({ done: 2 })], S0 + 1, T0 + 300);
    expect(getJobProgress('bg-settled')).toBeUndefined();
    // Let go once no such read or frame can land.
    sweepJobProgress(T0 + 100 + READ_LATE_MS + 1);
    expect(__keptBesideJobsForTests().settled).toBe(0);
  });
});


describe('slots the server removed', () => {
  const full = () => applyLiveProgress(JOB, Array.from({ length: 16 }, (_, i) => rec({ id: `s${i}`, done: i })), S0, T0);
  const frame = (extra: Record<string, unknown>) => ({
    command_id: JOB.commandId, thread_id: 't1', tool_call_id: 'call_1', agent: 'main', at: S0 + 1, ...extra,
  });

  it('make room for a new slot that the cap would otherwise drop', () => {
    full();
    applyLiveProgress(JOB, [rec({ id: 'new', done: 1 })], S0 + 1, T0 + 1000);
    expect(slots().map((r) => r.id)).not.toContain('new');
    resetJobProgress();
    full();
    applyLiveProgress(JOB, [rec({ id: 'new', done: 1 })], S0 + 1, T0 + 1000, [{ kind: 'progress', id: 's0' }]);
    const ids = slots().map((r) => r.id);
    expect(ids).toHaveLength(16);
    expect(ids).toContain('new');
    expect(ids).not.toContain('s0');
  });

  it('are read from a raw frame, a junk entry ignored', () => {
    full();
    applyCommandProgressFrame(frame({
      records: [{ kind: 'progress', id: 'new', done: 1 }],
      removed: [{ kind: 'progress', id: 's0' }, null, 'x', { kind: 'Bad Kind', id: 's1' }, { id: 'bad id!' }, 7],
    }));
    const ids = slots().map((r) => r.id);
    expect(ids).toHaveLength(16);
    expect(ids).toContain('new');
    expect(ids).not.toContain('s0');
    expect(ids).toContain('s1');
  });

  it('are applied from a frame with no records', () => {
    full();
    applyCommandProgressFrame(frame({ records: [], removed: [{ id: 's3' }] }));
    expect(slots().map((r) => r.id)).not.toContain('s3');
    expect(slots()).toHaveLength(15);
  });

  it('leave a slot written later than the removal', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', done: 1 })], S0 + 20, T0);
    const job = getJobProgress(JOB.commandId);
    applyLiveProgress(JOB, [], S0 + 10, T0 + 1000, [{ kind: 'progress', id: 'a' }]);
    expect(slots()).toEqual([rec({ id: 'a', done: 1 })]);
    expect(getJobProgress(JOB.commandId)).toBe(job);
  });

  it('alone remove and replace the job, while one that removes nothing keeps it', () => {
    applyLiveProgress(JOB, [rec({ id: 'a' }), rec({ id: 'b' })], S0, T0);
    const job = getJobProgress(JOB.commandId);
    applyLiveProgress(JOB, [], S0 + 1, T0 + 1000, [{ kind: 'progress', id: 'nope' }]);
    expect(getJobProgress(JOB.commandId)).toBe(job);
    applyLiveProgress(JOB, [], S0 + 1, T0 + 2000, [{ kind: 'progress', id: 'a' }]);
    expect(getJobProgress(JOB.commandId)).not.toBe(job);
    expect(slots()).toEqual([rec({ id: 'b' })]);
  });

  it('do nothing to a job not held or one that ended', () => {
    applyLiveProgress(JOB, [], S0, T0, [{ kind: 'progress', id: 'a' }]);
    expect(getJobProgress(JOB.commandId)).toBeUndefined();
    // The removal is remembered all the same: a record of the slot older than it is refused.
    applyLiveProgress(JOB, [rec({ id: 'a' })], S0 - 1, T0);
    expect(getJobProgress(JOB.commandId)).toBeUndefined();
    applyLiveProgress(JOB, [rec({ id: 'a' })], S0 + 1, T0);
    endJob(JOB.commandId, T0 + 1000);
    const job = getJobProgress(JOB.commandId);
    applyLiveProgress(JOB, [], S0 + 2, T0 + 2000, [{ kind: 'progress', id: 'a' }]);
    expect(getJobProgress(JOB.commandId)).toBe(job);
    expect(job?.slots).toHaveLength(1);
  });
});

describe('a slot the server evicted', () => {
  it('is dropped by a read that leaves it out, when the page heard it before the read set out', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', state: 'done' }), rec({ id: 'b' })], S0, T0);
    applyLiveProgress(JOB, [rec({ id: 'late' })], S0 + 3, T0 + 1500);
    // The frame that removed `a` was lost; the read set out after it, and `late` came while the read was out.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'b' }, S0), snap({ id: 'c' }, S0 + 2)] }], T0 + 1000, T0 + 2000);
    expect(slots().map((r) => r.id)).toEqual(['b', 'c', 'late']);
  });

  it('is not put back by a read that saw it before the removal, while a newer record still makes it again', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', state: 'done' }), rec({ id: 'b' })], S0, T0);
    applyLiveProgress(JOB, [rec({ id: 'c' })], S0 + 2, T0 + 1500, [{ kind: 'progress', id: 'a' }]);
    // The read set out before the removal and lands after it.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a', state: 'done' }, S0), snap({ id: 'b' }, S0)] }], T0 + 1000, T0 + 2000);
    expect(slots().map((r) => r.id)).toEqual(['b', 'c']);
    applyLiveProgress(JOB, [rec({ id: 'a', done: 1 })], S0 + 3, T0 + 3000);
    expect(slots().map((r) => r.id)).toEqual(['b', 'c', 'a']);
  });

  it('past the cap is the one that ended first, as on the server, not the first seen', () => {
    applyLiveProgress(JOB, Array.from({ length: 16 }, (_, i) => rec({ id: `s${i}` })), S0, T0);
    applyLiveProgress(JOB, [rec({ id: 's1', state: 'done' })], S0 + 1, T0 + 1000);
    applyLiveProgress(JOB, [rec({ id: 's0', state: 'done' })], S0 + 2, T0 + 2000);
    // The frame that removed `s1` was lost.
    applyLiveProgress(JOB, [rec({ id: 'new' })], S0 + 3, T0 + 3000);
    const ids = slots().map((r) => r.id);
    expect(ids).toHaveLength(16);
    expect(ids).toContain('s0');
    expect(ids).not.toContain('s1');
  });
});

describe('a slot the server evicted and opened again in one event', () => {
  const s = { kind: 'progress', id: 's' };
  const read = (records: TimedRecord[], from: number, now: number) => syncThreadProgress('t1', [{ commandId: JOB.commandId, records }], from, now);
  const drawn = () => getJobProgress(JOB.commandId)!.slots.map((slot) => [slot.record.id, slot.record.done, slot.data]);

  it('is the new slot alone, which no record older than the removal undoes', () => {
    applyLiveProgress(JOB, [rec({ id: 's', state: 'done', done: 5, total: 5, data: { old: 1 } }), rec({ id: 'b' })], S0, T0);
    // The removal goes first, then the record at the same time opens the slot afresh: last, with none of the old data.
    applyLiveProgress(JOB, [rec({ id: 's', done: 1, total: 9 })], S0 + 2, T0 + 1000, [s]);
    expect(drawn()).toEqual([['b', undefined, undefined], ['s', 1, undefined]]);
    // A read that set out before the event and saw the old slot.
    read([snap({ id: 's', state: 'done', done: 5, total: 5, data: { old: 1 } }, S0), snap({ id: 'b' }, S0)], T0 + 500, T0 + 1500);
    // An older live record of the old slot.
    applyLiveProgress(JOB, [rec({ id: 's', done: 4, total: 5 })], S0 + 1, T0 + 1600);
    expect(drawn()).toEqual([['b', undefined, undefined], ['s', 1, undefined]]);
    // A read of what that write left: the new slot at the removal's time, with its data.
    read([snap({ id: 'b' }, S0), snap({ id: 's', done: 1, total: 9, data: { fresh: 1 } }, S0 + 2)], T0 + 2000, T0 + 2500);
    expect(drawn()).toEqual([['b', undefined, undefined], ['s', 1, { fresh: 1 }]]);
  });

  it('read before the event, keeps the place the read gave it, ahead of a slot admitted after it', () => {
    // The server evicted `s`, opened it again, then admitted `b`; the read
    // of that lands before either event.
    applyLiveProgress(JOB, [rec({ id: 's', state: 'done', done: 5, total: 5, data: { old: 1 } })], S0, T0);
    read([snap({ id: 's', done: 1, total: 9, data: { fresh: 1 } }, S0 + 2), snap({ id: 'b' }, S0 + 3)], T0 + 500, T0 + 600);
    expect(drawn()).toEqual([['s', 1, { fresh: 1 }], ['b', undefined, undefined]]);
    applyLiveProgress(JOB, [rec({ id: 's', done: 1, total: 9 })], S0 + 2, T0 + 700, [s]);
    applyLiveProgress(JOB, [rec({ id: 'b' })], S0 + 3, T0 + 800);
    expect(drawn()).toEqual([['s', 1, { fresh: 1 }], ['b', undefined, undefined]]);
  });

  it('read before the event, keeps none of the old data once the event lands', () => {
    applyLiveProgress(JOB, [rec({ id: 's', state: 'done', done: 5, total: 5, data: { old: 1 } })], S0, T0);
    read([snap({ id: 's', done: 1, total: 9 }, S0 + 2)], T0 + 500, T0 + 600);
    applyLiveProgress(JOB, [rec({ id: 's', done: 1, total: 9 })], S0 + 2, T0 + 700, [s]);
    expect(drawn()).toEqual([['s', 1, undefined]]);
  });
});

describe('a read ahead of the feed', () => {
  it('keeps a frame still on its way from putting back a slot the read no longer has', () => {
    // On the server: a and b end, a then b, and c evicts a. The read of that
    // lands while the feed still carries a frame from before a ended.
    const others = Array.from({ length: 14 }, (_, i) => rec({ id: `r${i}` }));
    applyLiveProgress(JOB, [...others, rec({ id: 'a' }), rec({ id: 'b' })], S0, T0);
    syncThreadProgress('t1', [{
      commandId: JOB.commandId,
      records: [...others.map((r) => snap(r, S0)), snap({ id: 'b', state: 'done' }, S0 + 2), snap({ id: 'c' }, S0 + 3)],
    }], T0 + 3000, T0 + 3100);
    const ids = () => slots().map((r) => r.id);
    expect(ids()).toEqual([...others.map((r) => r.id), 'b', 'c']);
    applyLiveProgress(JOB, [rec({ id: 'a', done: 2 })], S0 + 0.5, T0 + 3200);
    expect(ids()).toEqual([...others.map((r) => r.id), 'b', 'c']);
    // A newer record opens it again.
    applyLiveProgress(JOB, [rec({ id: 'a', done: 3 })], S0 + 4, T0 + 4000, [{ kind: 'progress', id: 'b' }]);
    expect(ids()).toEqual([...others.map((r) => r.id), 'c', 'a']);
  });
});

describe('a slot as a renderer gets it', () => {
  const chart = { kind: 'p.chart', id: 'bt' };

  it("carries its payload in `data` alone, so a read at the record's own time leaves no second one", () => {
    applyLiveProgress(JOB, [rec({ ...chart, percent: 5, data: { v: 1 } })], S0, T0);
    expect(getJobProgress(JOB.commandId)!.slots[0].record.data).toBeUndefined();
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ ...chart, percent: 5 }, S0)] }], T0 + 500, T0 + 500);
    const [slot] = getJobProgress(JOB.commandId)!.slots;
    expect(slot.data).toBeUndefined();
    expect(slot.record.data).toBeUndefined();
  });

  it('is a new generation once removed and opened again, and the same one through updates', () => {
    applyLiveProgress(JOB, [rec({ ...chart, state: 'done', percent: 100 })], S0, T0);
    const first = getJobProgress(JOB.commandId)!.slots[0].gen;
    applyLiveProgress(JOB, [rec({ ...chart, percent: 5 })], S0 + 1, T0 + 1000, [chart]);
    const second = getJobProgress(JOB.commandId)!.slots[0].gen;
    expect(second).not.toBe(first);
    applyLiveProgress(JOB, [rec({ ...chart, percent: 6 })], S0 + 2, T0 + 2000);
    expect(getJobProgress(JOB.commandId)!.slots[0].gen).toBe(second);
  });
});

describe('an older read that lands after a newer one', () => {
  it('cannot put back a slot the newer read dropped', () => {
    applyLiveProgress(JOB, [rec({ id: 'a', state: 'done' }), rec({ id: 'b' })], S0, T0);
    // The frame removing `a` was lost; the newer read, which set out after it, lands first.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'b' }, S0)] }], T0 + 2000, T0 + 2500);
    expect(slots().map((r) => r.id)).toEqual(['b']);
    const job = getJobProgress(JOB.commandId);
    // The older read saw `a` before the server removed it.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a', state: 'done' }, S0), snap({ id: 'b' }, S0)] }], T0 + 1000, T0 + 3000);
    expect(getJobProgress(JOB.commandId)).toBe(job);
  });

  it("is still laid over another thread's jobs", () => {
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'a' }, S0)] }], T0 + 2000, T0 + 2500);
    syncThreadProgress('t2', [{ commandId: 'bg-t2', records: [snap({ id: 'x' }, S0)] }], T0 + 1000, T0 + 3000);
    expect(slots('bg-t2').map((r) => r.id)).toEqual(['x']);
  });
});

describe('the removals a job keeps', () => {
  /** Item `i` opens its slot and the server evicts it a second later. */
  const item = (i: number) => {
    applyLiveProgress(JOB, [rec({ id: `i${i}`, state: 'done' })], S0 + i * 2 + 1, T0 + i * 2000 + 1000);
    applyLiveProgress(JOB, [], S0 + i * 2 + 2, T0 + i * 2000 + 2000, [{ kind: 'progress', id: `i${i}` }]);
  };

  it('are bounded by how late a read may land, and a read that set out before one still cannot undo it', () => {
    applyLiveProgress(JOB, [rec({ id: 'keep' })], S0, T0);
    for (let i = 0; i < 200; i += 1) item(i);
    const end = T0 + 200 * 2000;
    expect(__removalsHeldForTests(JOB.commandId)).toBeLessThanOrEqual(READ_LATE_MS / 2000 + 1);
    // A read that set out before a removal let go lands past the bound, and is not laid over at all.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'keep' }, S0), snap({ id: 'i0', state: 'done' }, S0 + 1)] }], T0 + 1500, end + 100);
    expect(slots().map((r) => r.id)).toEqual(['keep']);
    // A read that set out before the last removal lands within the bound, which still holds that removal.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'keep' }, S0), snap({ id: 'i199', state: 'done' }, S0 + 399)] }], end - 1500, end + 200);
    expect(slots().map((r) => r.id)).toEqual(['keep']);
  });

  it('are let go once a read that set out after them lands, as no older read lands after it', () => {
    applyLiveProgress(JOB, [rec({ id: 'keep' })], S0, T0);
    for (let i = 0; i < 5; i += 1) item(i);
    expect(__removalsHeldForTests(JOB.commandId)).toBe(5);
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'keep' }, S0)] }], T0 + 7000, T0 + 12_000);
    expect(__removalsHeldForTests(JOB.commandId)).toBe(2);
    // An older read, which saw `i2` before its removal, lands after it.
    syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [snap({ id: 'keep' }, S0), snap({ id: 'i2', state: 'done' }, S0 + 5)] }], T0 + 5500, T0 + 12_500);
    expect(slots().map((r) => r.id)).toEqual(['keep']);
  });
});

describe('a read at the held slot\'s own time', () => {
  const read = (record: TimedRecord, now: number) => syncThreadProgress('t1', [{ commandId: JOB.commandId, records: [record] }], now, now);
  const heldWithoutData = () => {
    applyLiveProgress(JOB, [rec({ kind: 'p.chart', id: 'bt', percent: 10, data: { v: 1 } })], S0, T0);
    applyLiveProgress(JOB, [rec({ kind: 'p.chart', id: 'bt', percent: 20 })], S0 + 5, T0 + 5000);
    return getJobProgress(JOB.commandId)!.slots[0];
  };

  it('fills in the data the feed left out, the slot otherwise kept', () => {
    const before = heldWithoutData();
    read(snap({ kind: 'p.chart', id: 'bt', percent: 20, data: { v: 2 } }, S0 + 5), T0 + 6000);
    const [slot] = getJobProgress(JOB.commandId)!.slots;
    expect(slot.data).toEqual({ v: 2 });
    expect(slot).toMatchObject({ record: before.record, at: before.at, heardAt: before.heardAt });
  });

  it('changes nothing when its data is what is held', () => {
    heldWithoutData();
    read(snap({ kind: 'p.chart', id: 'bt', percent: 20, data: { v: 1 } }, S0 + 5), T0 + 6000);
    const job = getJobProgress(JOB.commandId);
    read(snap({ kind: 'p.chart', id: 'bt', percent: 20, data: { v: 1 } }, S0 + 5), T0 + 7000);
    expect(getJobProgress(JOB.commandId)).toBe(job);
  });

  it('is ignored when older, whatever its data', () => {
    heldWithoutData();
    const job = getJobProgress(JOB.commandId);
    read(snap({ kind: 'p.chart', id: 'bt', percent: 15, data: { v: 9 } }, S0 + 4), T0 + 6000);
    expect(getJobProgress(JOB.commandId)).toBe(job);
    expect(job!.slots[0].data).toEqual({ v: 1 });
  });
});

describe('a read of a slot', () => {
  const read = (records: TimedRecord[], now: number) => syncThreadProgress('t1', [{ commandId: JOB.commandId, records }], now, now);
  const chart = { kind: 'p.chart', id: 'bt' };
  const data = () => getJobProgress(JOB.commandId)!.slots[0].data;

  it('takes its data as the server has it, none included: an evicted slot opened again keeps none of the old', () => {
    // Ended with data, evicted at the cap and opened again with none; the frame saying so was lost.
    applyLiveProgress(JOB, [rec({ ...chart, state: 'done', percent: 100, data: { v: 1 } })], S0, T0);
    read([snap({ ...chart, percent: 5 }, S0 + 9)], T0 + 9500);
    expect(slots()).toEqual([rec({ ...chart, percent: 5 })]);
    expect(data()).toBeUndefined();
  });

  it('unchanged but for its data, or at the held one\'s own time, takes that data, none included', () => {
    applyLiveProgress(JOB, [rec({ ...chart, percent: 5, data: { v: 1 } })], S0, T0);
    read([snap({ ...chart, percent: 5 }, S0 + 3)], T0 + 3500);
    expect(data()).toBeUndefined();
    resetJobProgress();
    applyLiveProgress(JOB, [rec({ ...chart, percent: 5, data: { v: 1 } })], S0, T0);
    read([snap({ ...chart, percent: 5 }, S0)], T0 + 500);
    expect(data()).toBeUndefined();
  });

  it('while a live record without data keeps the slot\'s last', () => {
    applyLiveProgress(JOB, [rec({ ...chart, percent: 5, data: { v: 1 } })], S0, T0);
    applyLiveProgress(JOB, [rec({ ...chart, percent: 6 })], S0 + 1, T0 + 1000);
    expect(data()).toEqual({ v: 1 });
  });
});

describe('data the server held back', () => {
  afterEach(() => vi.useRealTimers());

  it("fills its slot in at the time of the change that held it back, the slot not heard from again", () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const frame = (records: object[], at: number, now: number) => {
      vi.setSystemTime(now);
      applyCommandProgressFrame({ command_id: JOB.commandId, tool_call_id: 'call_1', thread_id: 't1', agent: 'main', records, at });
    };
    const chart = { kind: 'p.chart', id: 'bt' };
    frame([{ ...chart, percent: 10, data: { v: 1 } }], S0, T0);
    frame([{ ...chart, percent: 20 }], S0 + 5, T0 + 5000);
    // The writer went quiet; its data goes on its own a while later.
    frame([{ ...chart, percent: 20, data: { v: 2 }, at: S0 + 5 }], S0 + 10, T0 + 10_000);
    const [slot] = getJobProgress(JOB.commandId)!.slots;
    expect(slot.data).toEqual({ v: 2 });
    expect([slot.at, slotHeardAt(slot)]).toEqual([S0 + 5, T0 + 5000]);
  });

  it('missed with its change, lays the change over the slot as of its own time', () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(T0);
    applyCommandProgressFrame({ command_id: JOB.commandId, thread_id: 't1', agent: 'main', records: [{ kind: 'p.chart', id: 'bt', percent: 10 }], at: S0 });
    vi.setSystemTime(T0 + 10_000);
    applyCommandProgressFrame({
      command_id: JOB.commandId, thread_id: 't1', agent: 'main', records: [{ kind: 'p.chart', id: 'bt', percent: 20, data: { v: 2 }, at: S0 + 5 }], at: S0 + 10,
    });
    const [slot] = getJobProgress(JOB.commandId)!.slots;
    expect([slot.record.percent, slot.data, slot.at, slotHeardAt(slot)]).toEqual([20, { v: 2 }, S0 + 5, T0 + 5000]);
  });
});

describe('what the store keeps beside its jobs', () => {
  afterEach(() => {
    resetJobProgress();
    vi.useRealTimers();
  });

  it('is let go by the sweep, which runs while any is held and stops once none is', () => {
    vi.useFakeTimers();
    vi.setSystemTime(T0);
    // A read that found no job, and a removal for a job the page never held.
    syncThreadProgress('t9', [], T0, T0);
    applyLiveProgress({ commandId: 'bg-unheld', threadId: 't9' }, [], S0, T0, [{ kind: 'progress', id: 'x' }]);
    expect(getJobProgress('bg-unheld')).toBeUndefined();
    expect(__keptBesideJobsForTests()).toEqual({ reads: 1, removals: 1, pastCalls: 0, settled: 0 });
    vi.advanceTimersByTime(2 * READ_LATE_MS + 1);
    expect(__keptBesideJobsForTests()).toEqual({ reads: 0, removals: 0, pastCalls: 0, settled: 0 });
    expect(vi.getTimerCount()).toBe(0);
  });

  it("lets go of a returned call's mark that no job came to, a while after it was last heard", () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(T0);
    // Handed off, its job never wrote progress.
    syncToolCallResult(call('call_9'), { command_id: 'bg-quiet' });
    expect(__keptBesideJobsForTests().pastCalls).toBe(1);
    sweepJobProgress(T0 + FORGET_AFTER_MS - 1);
    expect(__keptBesideJobsForTests().pastCalls).toBe(1);
    // A commands read naming it running hears of it again.
    syncThreadCommands([{ command_id: 'bg-quiet', status: 'running' }], T0 + FORGET_AFTER_MS - 1);
    sweepJobProgress(T0 + FORGET_AFTER_MS);
    expect(__keptBesideJobsForTests().pastCalls).toBe(1);
    sweepJobProgress(T0 + 2 * FORGET_AFTER_MS);
    expect(__keptBesideJobsForTests().pastCalls).toBe(0);
  });
});
