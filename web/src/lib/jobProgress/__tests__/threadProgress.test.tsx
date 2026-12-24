/**
 * The thread's progress read: made while the chat is in front and a turn, a
 * background command or a background subagent runs, its records cleaned as
 * they arrive, and laid over the job progress store. A read that fails, or
 * answers with something that is not a read, ends nothing.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '@/test/utils';
import { runAuthResets } from '@/lib/authResets';
import { applyLiveProgress, getJobProgress, getToolCallProgress, resetJobProgress } from '../store';

const client = vi.hoisted(() => ({ api: { get: vi.fn() } }));
vi.mock('@/api/client', () => client);

import { useThreadProgress } from '../threadProgress';

const THREAD = '7d1c2a4e-0b3f-4c55-9a61-2f8e5d9b0c17';
const NONE: { status: 'running' }[] = [];
const IDLE = { active: true, turnRunning: false, subagentsRunning: false, commands: NONE };
const call = (toolCallId: string) => ({ threadId: THREAD, agent: 'task:abc', toolCallId });

afterEach(() => {
  resetJobProgress();
  client.api.get.mockReset();
});

describe('useThreadProgress', () => {
  it("lays every job the read carries into the store, dropping a record it cannot place in time", async () => {
    client.api.get.mockResolvedValue({
      data: {
        jobs: [{
          command_id: 'bg-sub', tool_call_id: 'call_s',
          records: [{ id: 'dl', done: 2, total: 5, at: 1_900_000_000, age_s: 1 }, { id: 'untimed', done: 1 }],
        }],
      },
    });
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, turnRunning: true }));
    await waitFor(() => expect(getToolCallProgress(call('call_s'))?.slots).toHaveLength(1));
    expect(client.api.get).toHaveBeenCalledWith(`/api/v1/threads/${THREAD}/progress`);
    expect(getToolCallProgress(call('call_s'))).toMatchObject({ commandId: 'bg-sub', threadId: THREAD });
  });

  it("keeps each job on the lane the read names, so a main call of the same id never draws a subagent's job", async () => {
    client.api.get.mockResolvedValue({
      data: { jobs: [{ command_id: 'bg-sub', tool_call_id: 'functions.Bash:0', agent: 'task:abc', records: [{ id: 'dl', done: 2, at: 1_900_000_000, age_s: 1 }] }] },
    });
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, turnRunning: true }));
    await waitFor(() => expect(getJobProgress('bg-sub')?.agent).toBe('task:abc'));
    expect(getToolCallProgress(call('functions.Bash:0'))?.commandId).toBe('bg-sub');
    expect(getToolCallProgress({ ...call('functions.Bash:0'), agent: 'main' })).toBeUndefined();
  });

  it('drops a read that lands after a sign-out or an account switch', async () => {
    let answer: (value: unknown) => void = () => {};
    client.api.get.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, turnRunning: true }));
    await waitFor(() => expect(client.api.get).toHaveBeenCalledTimes(1));
    runAuthResets();
    await act(async () => {
      answer({ data: { jobs: [{ command_id: 'bg-old', tool_call_id: 'call_o', agent: 'main', records: [{ id: 'dl', done: 1, at: 1_900_000_000, age_s: 0 }] }] } });
    });
    expect(getJobProgress('bg-old')).toBeUndefined();
  });

  it('reads only while the chat is in front and a turn, a command or a subagent runs', async () => {
    client.api.get.mockResolvedValue({ data: { jobs: [] } });
    const running = [{ status: 'running' as const }];
    renderHookWithProviders(() => useThreadProgress(THREAD, IDLE));
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, active: false, turnRunning: true, subagentsRunning: true, commands: running }));
    renderHookWithProviders(() => useThreadProgress('__default__', { ...IDLE, turnRunning: true }));
    await act(async () => {});
    expect(client.api.get).not.toHaveBeenCalled();
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, commands: running }));
    await waitFor(() => expect(client.api.get).toHaveBeenCalledTimes(1));
  });

  it('reads while only background subagents run, as after a reload', async () => {
    client.api.get.mockResolvedValue({ data: { jobs: [] } });
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, subagentsRunning: true }));
    await waitFor(() => expect(client.api.get).toHaveBeenCalledTimes(1));
  });

  it.each([
    ['fails', () => Promise.reject(Object.assign(new Error('Request failed with status code 503'), { response: { status: 503 } }))],
    ['answers with no jobs list', () => Promise.resolve({ data: {} })],
    ['answers with a job it cannot name', () => Promise.resolve({ data: { jobs: [{ tool_call_id: 'x', records: [] }] } })],
  ])('ends nothing when the read %s', async (_case, answer) => {
    applyLiveProgress({ commandId: 'bg-live', threadId: THREAD, agent: 'main' }, [{ kind: 'progress', id: '', done: 1 }], 1, Date.now() - 60_000);
    client.api.get.mockImplementation(answer);
    renderHookWithProviders(() => useThreadProgress(THREAD, { ...IDLE, turnRunning: true }));
    await waitFor(() => expect(client.api.get).toHaveBeenCalledTimes(1));
    await act(async () => {});
    expect(getJobProgress('bg-live')?.ended).toBe(false);
  });
});
