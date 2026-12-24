/**
 * `command_progress` on the user feed lays a job's records into the job
 * progress store, in its call or handed off, a subagent's too, and its
 * `ended` frame closes the job.
 */
import { QueryClient } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { getJobProgress, getToolCallProgress, resetJobProgress } from '@/lib/jobProgress/store';

const transport = vi.hoisted(() => ({
  getAuthHeaders: vi.fn(),
  streamFetch: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/transport', () => transport);

import { startThreadLifecycleFeed, stopThreadLifecycleFeed } from '../feedClient';

let emit: (event: Record<string, unknown>) => void = () => {};

beforeEach(async () => {
  vi.useFakeTimers();
  transport.getAuthHeaders.mockResolvedValue({});
  transport.streamFetch.mockImplementation(
    (_url: string, opts: RequestInit, onEvent: (event: Record<string, unknown>) => void) =>
      new Promise((resolve) => {
        emit = onEvent;
        (opts.signal as AbortSignal).addEventListener('abort', () => resolve({ disconnected: false, aborted: true }));
      }),
  );
  startThreadLifecycleFeed(new QueryClient());
  await vi.advanceTimersByTimeAsync(0);
});

afterEach(async () => {
  stopThreadLifecycleFeed();
  await vi.advanceTimersByTimeAsync(0);
  vi.useRealTimers();
  vi.restoreAllMocks();
  resetJobProgress();
});

const frame = (over: Record<string, unknown>) => ({
  event: 'thread_lifecycle',
  v: 1,
  type: 'command_progress',
  thread_id: 't1',
  workspace_id: 'w1',
  run_id: 'r1',
  command_id: 'bg-feedfeedfeed',
  tool_call_id: 'call_7',
  computer_id: 'c1',
  at: 1,
  ...over,
});

describe('command_progress on the user feed', () => {
  it("lays a job's records into the store under its tool call and thread", () => {
    emit(frame({ agent: 'main', records: [{ id: 'dl', done: 2, total: 8, message: 'x' }] }));
    emit(frame({ agent: 'main', records: [{ id: 'dl', done: 3, total: 8 }], at: 2 }));
    const job = getToolCallProgress({ threadId: 't1', agent: 'main', toolCallId: 'call_7' });
    expect(job).toMatchObject({ commandId: 'bg-feedfeedfeed', threadId: 't1', ended: false });
    expect(job?.slots.map((slot) => slot.record)).toEqual([{ kind: 'progress', id: 'dl', done: 3, total: 8 }]);
  });

  it("takes a subagent's job, whose envelope may name no run or workspace, and closes it on its ended frame", () => {
    emit(frame({ agent: 'task:abc', run_id: null, workspace_id: null, command_id: 'bg-sub', tool_call_id: 'sub_call', records: [{ id: '', percent: 5 }] }));
    expect(getToolCallProgress({ threadId: 't1', agent: 'task:abc', toolCallId: 'sub_call' })).toMatchObject({ commandId: 'bg-sub', ended: false });
    emit(frame({ agent: 'task:abc', command_id: 'bg-sub', tool_call_id: 'sub_call', ended: true, records: [] }));
    expect(getToolCallProgress({ threadId: 't1', agent: 'task:abc', toolCallId: 'sub_call' })?.ended).toBe(true);
  });

  it('names the call by its thread and lane, as call ids repeat across both', () => {
    emit(frame({ agent: 'main', command_id: 'bg-main', tool_call_id: 'functions.Bash:0', records: [{ id: '', done: 1 }] }));
    emit(frame({ agent: 'task:abc', command_id: 'bg-sub', tool_call_id: 'functions.Bash:0', records: [{ id: '', done: 2 }] }));
    emit(frame({ agent: 'main', thread_id: 't2', command_id: 'bg-t2', tool_call_id: 'functions.Bash:0', records: [{ id: '', done: 3 }] }));
    const of = (threadId: string, agent: string) => getToolCallProgress({ threadId, agent, toolCallId: 'functions.Bash:0' })?.commandId;
    expect([of('t1', 'main'), of('t1', 'task:abc'), of('t2', 'main')]).toEqual(['bg-main', 'bg-sub', 'bg-t2']);
  });

  it('drops records a frame cannot place in time', () => {
    emit(frame({ at: null, records: [{ id: '', percent: 10 }] }));
    expect(getJobProgress('bg-feedfeedfeed')).toBeUndefined();
  });
});
