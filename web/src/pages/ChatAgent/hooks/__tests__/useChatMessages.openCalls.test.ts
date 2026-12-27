/**
 * A call's record says whether it is running, and nothing else is asked. So
 * whatever ends or stops a turn has to say so on the calls it left with no
 * result, wherever they sit, or their rows and panels run forever.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '@/test/utils';
import { settleMountEffect } from './chatHookHarness';

vi.mock('react-i18next', () => ({ useTranslation: () => ({ t: (k: string) => k }) }));
vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('../utils/threadStorage', () => ({
  getStoredThreadId: vi.fn().mockReturnValue(null), setStoredThreadId: vi.fn(), removeStoredThreadId: vi.fn(),
}));
vi.mock('../../utils/api', async () => (await import('./chatHookHarness')).apiMockModule());

import { cancelWorkflow, getWorkflowStatus, replayThreadHistory, fetchThreadTurns, reconnectToWorkflowStream, sendChatMessageStream, sendHitlResponse } from '../../utils/api';
import { useChatMessages } from '../useChatMessages';
import { isCallOut, isCallRunning } from '../../components/callState';
import type { AssistantMessage } from '@/types/chat';

const mockStatus = getWorkflowStatus as Mock;
const mockReplay = replayThreadHistory as Mock;
const mockSend = sendChatMessageStream as Mock;
const mockResume = sendHitlResponse as Mock;

type Emit = (e: Record<string, unknown>) => void;
const INTERRUPT = 'int-1';
const ORDER = 'mcp__moomoo__trading_order_place';
const toolCalls = (name: string) => ({
  event: 'tool_calls', agent: 'model', id: 'm1', role: 'assistant', finish_reason: 'tool_calls',
  tool_calls: [{ id: 'c1', name, args: {}, type: 'tool_call' }],
});
const interrupt = {
  event: 'interrupt', interrupt_id: INTERRUPT,
  action_requests: [{ name: ORDER, args: {}, tool_call_id: 'c1', attempt_id: 'attempt-1' }],
};
const result = { event: 'tool_call_result', agent: 'tools', id: 'r1', role: 'assistant', tool_call_id: 'c1', content: 'placed' };

const metadata = { event: 'metadata', thread_id: 'th-x', run_id: 'run-2' };

/** Where the call `id` stands. */
function stateOf(messages: readonly unknown[], id = 'c1'): string {
  const call = messages.map((m) => (m as AssistantMessage).toolCallProcesses?.[id]).find(Boolean);
  if (!call) return 'none';
  if (call.toolCallResult) return 'answered';
  return isCallRunning(call) ? 'running' : isCallOut(call) ? 'paused' : 'ended';
}
const cardOf = (messages: readonly unknown[]) =>
  messages.map((m) => (m as AssistantMessage).toolApprovals?.[INTERRUPT]).find(Boolean)?.status;

beforeEach(() => {
  vi.clearAllMocks();
  mockReplay.mockReset().mockResolvedValue(undefined);
  mockSend.mockReset();
  mockResume.mockReset();
  (fetchThreadTurns as Mock).mockReset().mockResolvedValue({ turns: [], retry_checkpoint_id: null });
  mockStatus.mockReset().mockResolvedValue({ can_reconnect: false, status: 'completed' });
});

type Hook = { current: ReturnType<typeof useChatMessages> };
const tick = () => new Promise((r) => setTimeout(r, 0));

async function open(): Promise<Hook> {
  const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
  await waitFor(() => expect(mockReplay).toHaveBeenCalled());
  await settleMountEffect();
  return hook;
}

/** Sends a turn whose stream `stream` writes, resolved once that ends. */
async function send(stream: (emit: Emit) => unknown): Promise<Hook> {
  mockSend.mockImplementation(async (...args: unknown[]) => stream((args[3] as { onEvent: Emit }).onEvent));
  const hook = await open();
  await act(async () => { await hook.current.handleSendMessage('go'); });
  return hook;
}

const sendUntilApproval = () => send((emit) => { emit(toolCalls(ORDER)); emit(interrupt); return { disconnected: false }; });

/** Approves the call. The resume's stream stays open; `emit` writes to it and `end` ends it. */
async function approve(hook: Hook, first: Record<string, unknown>[] = [metadata]) {
  let emit!: Emit;
  let end!: (result?: Record<string, unknown>) => void;
  mockResume.mockImplementation(async (...args: unknown[]) => {
    const opts = args[3] as { onEvent: Emit; onRunIdResolved: (id: string) => void; signal: AbortSignal };
    emit = opts.onEvent;
    opts.onRunIdResolved('run-2');
    first.forEach(emit);
    return new Promise((resolve) => {
      end = (ended = { disconnected: false }) => resolve(ended);
      opts.signal.addEventListener('abort', () => resolve({ aborted: true }));
    });
  });
  await act(async () => {
    hook.current.handleApproveToolCall(INTERRUPT, INTERRUPT, { index: 0, count: 1 }, 'attempt-1');
    await tick();
  });
  return { emit: (e: Record<string, unknown>) => act(async () => { emit(e); }), end: (result?: Record<string, unknown>) => act(async () => { end(result); await tick(); }) };
}

describe('a call its turn left with no result', () => {
  it.each([
    ['ends cleanly', () => ({ disconnected: false })],
    ['fails to stream', () => { throw new Error('boom'); }],
  ])('ends when the turn %s', async (_how, end) => {
    const hook = await send((emit) => { emit(toolCalls('WebFetch')); return end(); });
    await waitFor(() => expect(stateOf(hook.current.messages)).toBe('ended'));
  });

  it('waits while the turn does, and runs again once the answer is taken', async () => {
    const hook = await sendUntilApproval();
    expect(stateOf(hook.current.messages)).toBe('paused');
    const resume = await approve(hook);
    expect(stateOf(hook.current.messages)).toBe('running');
    await resume.emit(result);
    await resume.end();
    expect(stateOf(hook.current.messages)).toBe('answered');
  });

  it('waits again when the answer is refused, so it can be given again', async () => {
    const hook = await sendUntilApproval();
    mockResume.mockRejectedValue({ status: 429, rateLimitInfo: { message: 'Out of credits' } });
    await act(async () => {
      hook.current.handleApproveToolCall(INTERRUPT, INTERRUPT, { index: 0, count: 1 }, 'attempt-1');
      await tick();
    });
    await settleMountEffect();
    expect([stateOf(hook.current.messages), cardOf(hook.current.messages)]).toEqual(['paused', 'pending']);
  });

  it('waits again when the refusal comes inside the stream, before any run', async () => {
    const hook = await sendUntilApproval();
    const resume = await approve(hook, [{ event: 'error', error: 'At capacity', code: 'writer_capacity' }]);
    await resume.end();
    expect([stateOf(hook.current.messages), cardOf(hook.current.messages)]).toEqual(['paused', 'pending']);
  });

  it('waits again when a refusal inside the stream is followed by a drop', async () => {
    const hook = await sendUntilApproval();
    mockStatus.mockReturnValue(new Promise(() => {}));
    const resume = await approve(hook, [{ event: 'error', error: 'Restarting', recovery: 'resend' }]);
    await resume.end({ disconnected: true });
    expect([stateOf(hook.current.messages), cardOf(hook.current.messages)]).toEqual(['paused', 'pending']);
  });

  it('stays answered when the page comes back before the run named itself', async () => {
    const hook = await sendUntilApproval();
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'active', run_id: 'run-2' });
    (reconnectToWorkflowStream as Mock).mockReturnValue(new Promise(() => {}));
    await approve(hook, [{ event: 'workspace_status', status: 'ready' }]);
    await act(async () => {
      window.dispatchEvent(new Event('pagehide'));
      window.dispatchEvent(new Event('pageshow'));
      await tick();
    });
    expect([stateOf(hook.current.messages), cardOf(hook.current.messages)]).toEqual(['running', 'approved']);
  });

  it('is over from the start when its run was stopped while still being set up', async () => {
    let emit!: Emit;
    mockSend.mockImplementation(async (...args: unknown[]) => {
      emit = (args[3] as { onEvent: Emit }).onEvent;
      emit({ event: 'workspace_status', status: 'starting' });
      return new Promise(() => {});
    });
    (cancelWorkflow as Mock).mockReturnValueOnce(new Promise(() => {}));
    const hook = await open();
    await act(async () => { void hook.current.handleSendMessage('go'); await tick(); });
    await act(async () => { void hook.current.stopWorkflow(); await tick(); });
    await act(async () => { emit(metadata); emit(toolCalls('Bash')); });
    expect(stateOf(hook.current.messages)).toBe('ended');
  });

  it('waits after a second pause, though the first answer settles only then', async () => {
    const hook = await sendUntilApproval();
    const resume = await approve(hook);
    await resume.emit(interrupt);
    await resume.end();
    expect(stateOf(hook.current.messages)).toBe('paused');
  });

  it('is not paused by the stream of the turn its answer already moved on from', async () => {
    // The interrupt shows its card before that stream ends, so the answer, and
    // the calls of the run it started, can come first.
    let endFirst!: () => void;
    mockSend.mockImplementation(async (...args: unknown[]) => {
      const { onEvent } = args[3] as { onEvent: Emit };
      onEvent(toolCalls(ORDER));
      onEvent(interrupt);
      await new Promise<void>((resolve) => { endFirst = resolve; });
      return { disconnected: false };
    });
    const hook = await open();
    await act(async () => { void hook.current.handleSendMessage('go'); await tick(); });
    const resume = await approve(hook);
    await resume.emit({ ...toolCalls('Bash'), id: 'm2', tool_calls: [{ id: 'c2', name: 'Bash', args: {}, type: 'tool_call' }] });
    await act(async () => { endFirst(); await tick(); });
    expect([stateOf(hook.current.messages), stateOf(hook.current.messages, 'c2')]).toEqual(['running', 'running']);
  });

  it.each([
    ['running, on the bubble before', [metadata], []],
    ['still being set up, which then starts', [{ event: 'turn_held', status: 'held', reason: 'computer' }], [metadata]],
  ])('ends when the user stops the run that answered its pause %s', async (_when, first, late) => {
    const hook = await sendUntilApproval();
    const resume = await approve(hook, first);
    // Its cancel is still on its way, which the reader waits for during setup.
    (cancelWorkflow as Mock).mockReturnValueOnce(new Promise(() => {}));
    await act(async () => { void hook.current.stopWorkflow(); await tick(); });
    for (const event of late) await resume.emit(event);
    expect(stateOf(hook.current.messages)).toBe('ended');
  });
});

describe('a call a reload finds with no result', () => {
  const replay = (events: Record<string, unknown>[]) => mockReplay.mockImplementation(async (...args: unknown[]) => {
    const emit = args.find((a) => typeof a === 'function') as Emit;
    events.forEach((event, i) => emit({ ...event, _eventId: i + 1 }));
  });
  const paused = [
    { event: 'user_message', content: 'go', turn_index: 0 },
    { ...toolCalls(ORDER), turn_index: 0 },
    { ...interrupt, turn_index: 0 },
  ];
  const resumed = { event: 'user_message', content: '', turn_index: 1, metadata: { hitl_interrupt_ids: [INTERRUPT], hitl_answers: { [INTERRUPT]: null } } };

  it('waits when its turn does', async () => {
    replay(paused);
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(stateOf(hook.current.messages)).toBe('paused'));
  });

  it('waits when the run that answered it paused on it again', async () => {
    replay([...paused, resumed, { ...interrupt, turn_index: 1 }]);
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(stateOf(hook.current.messages)).toBe('paused'));
  });

  it('runs while the run that answered it does', async () => {
    replay([...paused, resumed]);
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'active', run_id: 'run-2' });
    (reconnectToWorkflowStream as Mock).mockReturnValue(new Promise(() => {}));
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(stateOf(hook.current.messages)).toBe('running'));
  });

  it('runs on when the same answer rejected another call and said why', async () => {
    replay([...paused, { ...resumed, content: 'too large' }]);
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'active', run_id: 'run-2' });
    (reconnectToWorkflowStream as Mock).mockReturnValue(new Promise(() => {}));
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(stateOf(hook.current.messages)).toBe('running'));
  });

  it('runs on with a steer still waiting to reach its turn', async () => {
    replay([paused[0], { ...toolCalls('Bash'), turn_index: 0 }]);
    mockStatus.mockResolvedValue({
      can_reconnect: true, status: 'active', run_id: 'run-1', pending_steers: [{ content: 'also check Q3', request_key: 'k1' }],
    });
    (reconnectToWorkflowStream as Mock).mockReturnValue(new Promise(() => {}));
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(hook.current.messages.some((m) => (m as { steering?: boolean }).steering)).toBe(true));
    await settleMountEffect();
    expect(stateOf(hook.current.messages)).toBe('running');
  });

  it.each([
    ['one nobody asked for', { content: 'report', query_type: 'system' }],
    ['one that opens with a notice', { content: 'restarted', query_type: 'something_new' }],
  ])('is over when the turn running now is a later one, %s', async (_what, opener) => {
    replay([paused[0], { ...toolCalls('Bash'), turn_index: 0 }, { event: 'user_message', turn_index: 1, ...opener }]);
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'active', run_id: 'run-2' });
    (reconnectToWorkflowStream as Mock).mockReturnValue(new Promise(() => {}));
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(reconnectToWorkflowStream).toHaveBeenCalled());
    await settleMountEffect();
    expect(stateOf(hook.current.messages)).toBe('ended');
  });

  it('is over when a later message was sent', async () => {
    replay([...paused, { event: 'user_message', content: 'never mind', turn_index: 1 }]);
    const { result: hook } = renderHookWithProviders(() => useChatMessages('ws-x', 'th-x'));
    await waitFor(() => expect(hook.current.messages.length).toBeGreaterThan(2));
    await settleMountEffect();
    expect(stateOf(hook.current.messages)).toBe('ended');
  });
});

it('leaves a thread with no run free to send, when a resume was out on the one before', async () => {
  mockSend.mockImplementation(async (...args: unknown[]) => {
    const { onEvent } = args[3] as { onEvent: Emit };
    onEvent(toolCalls(ORDER));
    onEvent(interrupt);
    return { disconnected: false };
  });
  let shown = 'th-x';
  const { result: hook, rerender } = renderHookWithProviders(() => useChatMessages('ws-x', shown));
  await waitFor(() => expect(mockReplay).toHaveBeenCalled());
  await settleMountEffect();
  await act(async () => { await hook.current.handleSendMessage('go'); });
  await approve(hook as Hook);
  expect(hook.current.isLoading).toBe(true);
  await act(async () => { shown = 'th-y'; rerender(); await tick(); });
  await waitFor(() => expect(hook.current.isLoading).toBe(false));
});
