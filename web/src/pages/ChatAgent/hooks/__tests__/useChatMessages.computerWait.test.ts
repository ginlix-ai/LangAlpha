/**
 * A turn whose computer went away waits on the server and runs by itself
 * later. The thread's status and the `run_end` that parked it say so, a
 * message sent meanwhile joins it, and the user may stop it.
 *
 * Real hook internals; only the api module (the transport) is mocked.
 */
import { beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { act, waitFor } from '@testing-library/react';

import { endComputerWait, useComputerWait } from '@/lib/threadLifecycle/computerWait';
import { renderHookWithProviders } from '@/test/utils';

import { settleMountEffect, threadStatus } from './chatHookHarness';

vi.mock('react-i18next', () => ({ useTranslation: () => ({ t: (k: string) => k }) }));
vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('../utils/threadStorage', () => ({
  getStoredThreadId: vi.fn().mockReturnValue(null),
  setStoredThreadId: vi.fn(),
  removeStoredThreadId: vi.fn(),
}));
vi.mock('../../utils/api', async () => (await import('./chatHookHarness')).apiMockModule());
vi.mock('../../utils/api/workflowStatus', async () => ({ getWorkflowStatus: (await import('../../utils/api')).getWorkflowStatus }));

import { cancelWorkflow, getWorkflowStatus, replayThreadHistory, sendChatMessageStream, sendRetryStream } from '../../utils/api';
import { readComputerWait } from '../../session/computerWait';
import { useChatMessages } from '../useChatMessages';
import type { MessageRecord } from '../utils/types';

const mockSend = sendChatMessageStream as Mock;
const mockRetry = sendRetryStream as Mock;
const mockStatus = getWorkflowStatus as Mock;
const mockReplay = replayThreadHistory as Mock;
const mockCancel = cancelWorkflow as Mock;

const WAIT = {
  run_id: 'run-0', user_id: 'u-1', computer_id: 'c-1', computer_name: 'mini', began: false, answers_without: true, outage: false,
};

type Emit = (e: Record<string, unknown>) => void;

/** One turn whose computer was away when it was sent. */
const unsentTurn = (stoppedBy: string) => async (_tid: string, onEvent: Emit) => {
  onEvent({ event: 'user_message', turn_index: 0, content: 'compare NVDA and AMD', run_id: 'run-0' });
  onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', turn_index: 0, finish_reason: 'stopped', stopped_by: stoppedBy });
  onEvent({ event: 'replay_done', thread_id: 'th-1' });
};

async function mount(status: Record<string, unknown>, stoppedBy = 'computer_lost') {
  mockReplay.mockImplementation(unsentTurn(stoppedBy));
  mockStatus.mockResolvedValue(threadStatus({ status: 'cancelled', latest_turn_index: 0, ...status }));
  let open = 'th-1';
  const hook = renderHookWithProviders(() => ({ chat: useChatMessages('ws', open), wait: useComputerWait('th-1') }));
  await settleMountEffect();
  await waitFor(() => expect(hook.result.current.chat.isLoadingHistory).toBe(false));
  return { ...hook, moveTo: (threadId: string) => { open = threadId; hook.rerender(); } };
}

type Hook = Awaited<ReturnType<typeof mount>>;
const rows = (hook: Hook) => hook.result.current.chat.liveMessages.get() as MessageRecord[];

describe('useChatMessages: a turn that waits for its computer', () => {
  beforeEach(() => vi.clearAllMocks());

  it('is read off the status as the thread opens', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    expect(hook.result.current.wait).toEqual(readComputerWait(WAIT));
  });

  it('is told by the run_end that parked it, and the line of the first minute goes', async () => {
    const hook = await mount({});
    let end: () => void = () => {};
    mockSend.mockImplementation(async (_m, _w, _t, { onEvent }: { onEvent: Emit }) => {
      onEvent({ event: 'metadata', run_id: 'run-1', thread_id: 'th-1', turn_index: 1 });
      onEvent({ event: 'workspace_status', status: 'waiting', computer_id: 'c-1' });
      await new Promise<void>((resolve) => { end = resolve; });
      onEvent({
        event: 'run_end', run_id: 'run-1', thread_id: 'th-1', outcome: 'cancelled', stopped_by: 'computer_lost',
        waiting_for_computer: { ...WAIT, run_id: 'run-1' },
      });
      return { disconnected: false };
    });
    act(() => { void hook.result.current.chat.handleSendMessage('and margins'); });
    await waitFor(() => expect(hook.result.current.chat.turnStatus.computerAway).toBe(true));

    await act(async () => { end(); });
    await waitFor(() => expect(hook.result.current.chat.isLoading).toBe(false));
    expect(hook.result.current.wait?.runId).toBe('run-1');
    expect(hook.result.current.chat.turnStatus.computerAway).toBe(false);
  });

  it('takes a message sent meanwhile as one more for the same turn', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    mockSend.mockImplementation(async (_m, _w, _t, { onEvent }: { onEvent: Emit }) => {
      onEvent({ event: 'steering_accepted', thread_id: 'th-1', waiting_run_id: 'run-0', position: 1 });
      return { disconnected: false };
    });
    await act(async () => { await hook.result.current.chat.handleSendMessage('and margins'); });

    const added = rows(hook).filter((m) => m.content === 'and margins');
    expect(added).toHaveLength(1);
    expect(added[0]).toMatchObject({ role: 'user', steering: true, steerAccepted: true, steeredRunId: 'run-0' });
    // No reply of its own, and the wait goes on.
    expect(rows(hook).at(-1)?.role).toBe('user');
    expect(hook.result.current.wait?.runId).toBe('run-0');
    expect(hook.result.current.chat.isLoading).toBe(false);
  });

  it('reads the wait a message joined when this view never heard of it', async () => {
    const hook = await mount({});
    expect(hook.result.current.wait).toBeNull();
    mockStatus.mockResolvedValue(threadStatus({ status: 'cancelled', latest_turn_index: 0, waiting_for_computer: WAIT }));
    mockSend.mockImplementation(async (_m, _w, _t, { onEvent }: { onEvent: Emit }) => {
      onEvent({ event: 'steering_accepted', thread_id: 'th-1', waiting_run_id: 'run-0', position: 1 });
      return { disconnected: false };
    });
    await act(async () => { await hook.result.current.chat.handleSendMessage('and margins'); });
    await waitFor(() => expect(hook.result.current.wait?.runId).toBe('run-0'));
  });

  it('queues a message with a file behind the turn that waits', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    mockSend.mockImplementation(async (_m, _w, _t, { onEvent }: { onEvent: Emit }) => {
      onEvent({ event: 'steering_accepted', thread_id: 'th-1', waiting_run_id: 'run-0', position: 1, next_turn: true });
      return { disconnected: false };
    });
    await act(async () => {
      await hook.result.current.chat.handleSendMessage('and this file', [{ type: 'file', attachment_id: 'a-1', description: 'q3.csv' }]);
    });

    expect(hook.result.current.chat.queuedTurns).toMatchObject([{ content: 'and this file' }]);
    expect(rows(hook).filter((m) => m.content === 'and this file')).toEqual([]);
    expect(hook.result.current.wait?.runId).toBe('run-0');
    expect(hook.result.current.chat.isLoading).toBe(false);
  });

  it('ends at the user\'s stop, which gives back what joined it', async () => {
    const hook = await mount({
      waiting_for_computer: WAIT,
      pending_steers: [{ content: 'and margins', request_key: 'rk-1', timestamp: 1_700_000_000 }],
    });
    mockCancel.mockResolvedValue({
      cancelled: true, message: 'ok', returned_steers: [{ content: 'and margins', request_key: 'rk-1' }],
    });
    await act(async () => { await hook.result.current.chat.cancelComputerWait(hook.result.current.wait!); });

    expect(mockCancel).toHaveBeenCalledWith('th-1', 'run-0');
    expect(hook.result.current.wait).toBeNull();
    expect(rows(hook).filter((m) => m.steering)).toEqual([]);
    expect(rows(hook).findLast((m) => m.role === 'assistant')?.stopped).toBe(true);
    expect(hook.result.current.chat.returnedSteering).toContain('and margins');
  });

  it('gives them back once, however often Cancel is pressed', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    let stopped: (outcome: unknown) => void = () => {};
    mockCancel.mockReturnValue(new Promise((resolve) => { stopped = resolve; }));
    const presses: Promise<void>[] = [];
    act(() => { for (let i = 0; i < 2; i++) presses.push(hook.result.current.chat.cancelComputerWait(hook.result.current.wait!)); });
    await act(async () => {
      stopped({ cancelled: true, message: 'ok', returned_steers: [{ content: 'and margins', request_key: 'rk-1' }] });
      await Promise.all(presses);
    });
    expect(mockCancel).toHaveBeenCalledTimes(1);
    expect(hook.result.current.chat.returnedSteering).toBe('and margins');
  });

  it('stops nothing in the thread the view moved to while the stop was on its way', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    let stopped: (outcome: unknown) => void = () => {};
    mockCancel.mockReturnValue(new Promise((resolve) => { stopped = resolve; }));
    let cancelled: Promise<void> = Promise.resolve();
    act(() => { cancelled = hook.result.current.chat.cancelComputerWait(hook.result.current.wait!); });
    hook.moveTo('th-2');
    await waitFor(() => expect(mockReplay.mock.calls.at(-1)?.[0]).toBe('th-2'));
    await waitFor(() => expect(rows(hook).at(-1)?.stopped).toBe('computer_lost'));
    await act(async () => { stopped({ cancelled: true, message: 'ok' }); await cancelled; });
    await waitFor(() => expect(hook.result.current.wait).toBeNull());
    expect(rows(hook).at(-1)?.stopped).toBe('computer_lost');
  });

  it('gives back what joined it though the wait ended before the stop did', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    // The first answer is lost, and the second finds the turn already running.
    mockCancel.mockRejectedValueOnce(new Error('Network Error')).mockResolvedValue({
      cancelled: false, message: 'ok', returned_steers: [{ content: 'and margins', request_key: 'rk-1' }],
    });
    const loads = mockReplay.mock.calls.length;
    await act(async () => { await hook.result.current.chat.cancelComputerWait(hook.result.current.wait!); });
    expect(mockCancel).toHaveBeenCalledTimes(2);
    expect(hook.result.current.chat.returnedSteering).toContain('and margins');
    await waitFor(() => expect(mockReplay.mock.calls.length).toBeGreaterThan(loads));
  });

  it('loads what became of the turn once its wait is over, and only then says it went unsent', async () => {
    const hook = await mount({ waiting_for_computer: WAIT });
    mockStatus.mockResolvedValue(threadStatus({ status: 'cancelled', latest_turn_index: 0 }));
    mockReplay.mockImplementation(unsentTurn('not_sent'));
    const loads = mockReplay.mock.calls.length;
    act(() => endComputerWait(hook.queryClient, 'th-1'));
    expect(rows(hook).at(-1)?.stopped).toBe('computer_lost');
    await waitFor(() => expect(rows(hook).at(-1)?.stopped).toBe('not_sent'));
    expect(hook.result.current.wait).toBeNull();
    expect(mockReplay.mock.calls.length).toBe(loads + 1);
  });

  it('is sent again from where it stood once its day is over', async () => {
    const hook = await mount({}, 'not_sent');
    expect(hook.result.current.wait).toBeNull();
    mockRetry.mockResolvedValue({ disconnected: false });
    await act(async () => { await hook.result.current.chat.handleRetry(); });
    expect(mockRetry).toHaveBeenCalledTimes(1);
    // The reply of the turn that never ran gives way to the new attempt's.
    expect(rows(hook).filter((m) => m.role === 'assistant')).toHaveLength(1);
  });
});
