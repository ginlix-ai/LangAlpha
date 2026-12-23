/**
 * Tests for the hard-stop flow (stopWorkflow) in useChatMessages.
 *
 * stopWorkflow() turns the chat "stop" control into an immediate,
 * state-preserving hard cancel:
 *  (a) aborts the main stream reader (the signal threaded into
 *      sendChatMessageStream) so the stop feels instant;
 *  (b) finalizes the open assistant message through the real handler pipeline —
 *      the open reasoning block closes (reasoningComplete) and the message gets
 *      a `stopped` flag — and clears isLoading;
 *  (c) POSTs /cancel with ONE retry, then an error toast on failure;
 *  (d) is idempotent on a double-click (no duplicate synthetic events).
 *
 * An aborted stream is swallowed: no error banner, no double cleanup.
 *
 * We use the REAL streamEventHandlers so the reasoning-close + stopped flag are
 * observable on result.current.messages, but mock the api + toast modules.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { userLocalStorage } from '@/lib/userStorage';
import { forgetShared, lastShared, onSideChatAccepted } from '../utils/sideChatBookmarks';
import type { Mock } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '@/test/utils';

vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (k: string) => k }),
}));

vi.mock('@/lib/supabase', () => ({ supabase: null }));

vi.mock('../utils/threadStorage', () => ({
  getStoredThreadId: vi.fn().mockReturnValue(null),
  setStoredThreadId: vi.fn(),
  removeStoredThreadId: vi.fn(),
}));

const toastMock = vi.fn();
vi.mock('@/components/ui/use-toast', () => ({
  toast: (...args: unknown[]) => toastMock(...args),
}));

vi.mock('../../utils/api', async () => (await import('./chatHookHarness')).apiMockModule());

import { sendChatMessageStream, cancelWorkflow, getWorkflowStatus, reconnectToWorkflowStream } from '../../utils/api';
import { useChatMessages } from '../useChatMessages';
import type { AssistantMessage } from '@/types/chat';
import { settleMountEffect } from './chatHookHarness';
import { queryKeys } from '@/lib/queryKeys';

const mockSendStream = sendChatMessageStream as Mock;
const mockCancel = cancelWorkflow as Mock;
const mockStatus = getWorkflowStatus as Mock;
const mockReconnect = reconnectToWorkflowStream as Mock;

type OnEvent = (e: Record<string, unknown>) => void;

interface Deferred<T> {
  promise: Promise<T>;
  resolve: (v: T) => void;
}
function deferred<T>(): Deferred<T> {
  let resolve!: (v: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

/** Find the open reasoning process across the assistant message. */
function findReasoning(msg: AssistantMessage | undefined) {
  if (!msg) return null;
  const procs = (msg.reasoningProcesses as unknown as Record<string, Record<string, unknown>>) || {};
  const keys = Object.keys(procs);
  return keys.length ? procs[keys[keys.length - 1]] : null;
}

/** Mounts the hook and lets the thread's load settle, since the composer stays closed until it does. */
async function mountSettled() {
  const view = renderHookWithProviders(() => useChatMessages('ws-stop', 'th-stop'));
  await settleMountEffect();
  return view;
}

describe('useChatMessages — stopWorkflow (hard stop)', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    // The real envelope: `cancelled` + a `state` naming why, when it did
    // nothing. (`{ success: true }` was never a shape this endpoint returned.)
    mockCancel.mockResolvedValue({ cancelled: true, message: 'Cancellation signal sent.' });
  });

  /**
   * Drive a send that opens a reasoning block, then leaves the stream hanging
   * so isLoading stays true and the reasoning block stays open.
   * Returns the captured signal + assistant message id + the hang deferred.
   */
  async function startHangingSendWithReasoning(
    result: { current: ReturnType<typeof useChatMessages> },
  ) {
    const hang = deferred<{ disconnected: boolean; aborted: boolean }>();
    let capturedSignal: AbortSignal | undefined;

    mockSendStream.mockImplementation(
      async (...args: unknown[]) => {
        const onEvent = (args[3] as { onEvent: OnEvent }).onEvent;
        capturedSignal = (args[3] as { signal: AbortSignal }).signal;
        // metadata first (latches run_id), then open a reasoning block.
        onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1' });
        onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'reasoning_signal', content: 'start' });
        onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'reasoning', content: 'thinking hard...' });
        return hang.promise;
      },
    );

    let send: Promise<unknown> = Promise.resolve();
    await act(async () => {
      send = result.current.handleSendMessage('analyze AAPL');
      await Promise.resolve();
      await Promise.resolve();
    });

    await waitFor(() => expect(result.current.isLoading).toBe(true));

    return { hang, getSignal: () => capturedSignal, send };
  }

  it('aborts the controller, clears isLoading, and closes the open reasoning block synchronously', async () => {
    const { result } = await mountSettled();
    const { hang, getSignal, send } = await startHangingSendWithReasoning(result);

    // Sanity: the reasoning block is open before stop.
    const before = result.current.messages.find((m) => m.role === 'assistant') as AssistantMessage;
    expect(findReasoning(before)?.reasoningComplete).toBeFalsy();
    expect(getSignal()?.aborted).toBe(false);

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // (a) the reader's signal was aborted.
    expect(getSignal()?.aborted).toBe(true);
    // (b) loading cleared.
    expect(result.current.isLoading).toBe(false);
    // (b) open reasoning block closed + message stamped stopped.
    const after = result.current.messages.find((m) => m.role === 'assistant') as AssistantMessage;
    expect(findReasoning(after)?.reasoningComplete).toBe(true);
    expect(findReasoning(after)?.isReasoning).toBe(false);
    expect((after as { stopped?: boolean }).stopped).toBe(true);
    expect(after.isStreaming).toBe(false);
    // (c) cancel POSTed once (success → no retry, no toast). Second arg is the
    // run id captured at stop entry, so a slow/retried cancel can't hit a newer
    // turn (the send latched run-1 from its metadata event).
    expect(mockCancel).toHaveBeenCalledTimes(1);
    expect(mockCancel).toHaveBeenCalledWith('th-stop', 'run-1');
    expect(toastMock).not.toHaveBeenCalled();
    // No error banner from the aborted stream.
    expect(result.current.messageError).toBeNull();

    // Resolve the hanging send as aborted; the finally must not re-toggle state.
    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
    expect(result.current.isLoading).toBe(false);
    expect(result.current.messageError).toBeNull();
  });

  it.each([
    { writer: undefined, expected: { id: 'primary', effort: 'high' } },
    { writer: { id: 'fallback', effort: 'low' }, expected: { id: 'fallback', effort: 'low' } },
    { writer: null, expected: undefined },
  ])('stops at the last visible text and its writer after a fallback notice ($writer)', async ({ writer, expected }) => {
    const { result } = await mountSettled();
    const hang = deferred<{ disconnected: boolean; aborted: boolean }>();
    mockSendStream.mockImplementationOnce(async (_ws, _tid, _body, { onEvent }) => {
      onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1', turn_index: 0, model: 'primary', reasoning_effort: 'high' });
      const text = { event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'text' };
      onEvent({ ...text, content: 'first', _eventId: 5 });
      onEvent({ event: 'model_fallback', from_model: 'primary', to_model: 'fallback', _eventId: 6 });
      if (writer !== undefined) onEvent({ ...text, content: ' second', reply_model: writer, _eventId: 7 });
      return hang.promise;
    });
    let send: Promise<unknown> = Promise.resolve();
    await act(async () => { send = result.current.handleSendMessage('question'); });
    const reply = () => result.current.liveMessages.get().find((m) => m.role === 'assistant') as AssistantMessage;
    const visible = writer === undefined ? 'first' : 'first second';
    await waitFor(() => expect(reply()?.content).toBe(visible));
    await act(async () => { await result.current.stopWorkflow(); });
    expect(result.current.isLoading).toBe(false);
    expect(mockReconnect).not.toHaveBeenCalled();
    await act(async () => {
      hang.resolve({ disconnected: false, aborted: true });
      await send;
    });
    expect(reply().stopped).toBe(true);
    expect(reply().content).toBe(visible);
    expect(reply().turnModel).toEqual(expected);
  });

  it('while the computer starts, cancels first and drops the reader once the server has it', async () => {
    // A send that drops during setup ends as a dropped send, not a stop, so
    // the turn would never read as stopped for anyone else watching it.
    const { result } = await mountSettled();
    const hang = deferred<{ disconnected: boolean; aborted: boolean }>();
    let signal: AbortSignal | undefined;
    mockSendStream.mockImplementation(async (...args: unknown[]) => {
      const { onEvent, signal: s } = args[3] as { onEvent: OnEvent; signal: AbortSignal };
      signal = s;
      onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1' });
      onEvent({ event: 'workspace_status', status: 'starting' });
      return hang.promise;
    });
    const cancel = deferred<{ cancelled: boolean }>();
    mockCancel.mockReturnValue(cancel.promise);

    let send: Promise<unknown> = Promise.resolve();
    act(() => { send = result.current.handleSendMessage('analyze AAPL'); });
    await waitFor(() => expect(result.current.turnStatus.workspaceStarting).toBe('starting'));

    let stopped: Promise<unknown> = Promise.resolve();
    act(() => { stopped = result.current.stopWorkflow(); });
    expect(mockCancel).toHaveBeenCalledTimes(1);
    expect(mockCancel).toHaveBeenCalledWith('th-stop', 'run-1');
    expect(signal?.aborted).toBe(false);
    expect(result.current.isLoading).toBe(false);

    await act(async () => {
      cancel.resolve({ cancelled: true });
      await stopped;
    });
    expect(signal?.aborted).toBe(true);
    expect(mockCancel).toHaveBeenCalledTimes(1);
    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it('clears the in-flight tool-call "generating" row on stop (no lingering shimmer)', async () => {
    const { result } = await mountSettled();

    const hang = deferred<{ disconnected: boolean; aborted: boolean }>();
    mockSendStream.mockImplementation(async (...args: unknown[]) => {
      const onEvent = (args[3] as { onEvent: OnEvent }).onEvent;
      onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1' });
      // An in-flight tool call: args still streaming, no tool_calls completion
      // and no result — this is what renders the "generating (~N chars)…" shimmer.
      onEvent({ event: 'tool_call_chunks', tool_call_chunks: [{ name: 'web_search', args: '{"query":"AAPL ' }] });
      return hang.promise;
    });

    let send: Promise<unknown> = Promise.resolve();
    await act(async () => {
      send = result.current.handleSendMessage('analyze AAPL');
      await Promise.resolve();
      await Promise.resolve();
    });
    await waitFor(() => expect(result.current.isLoading).toBe(true));

    // Before stop: the preparing tool-call chunks are present (shimmer on),
    // applied to the live transcript on the next frame. The stop below must
    // finalize that, not the structure-only `messages`.
    await waitFor(() => {
      const before = result.current.liveMessages.get().find((m) => m.role === 'assistant') as AssistantMessage;
      expect(Object.keys((before.pendingToolCallChunks as Record<string, unknown>) || {}).length).toBeGreaterThan(0);
    });

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // After stop: chunks cleared → preparingToolCall is null → no shimmer.
    const after = result.current.messages.find((m) => m.role === 'assistant') as AssistantMessage;
    expect(Object.keys((after.pendingToolCallChunks as Record<string, unknown>) || {})).toHaveLength(0);
    expect((after as { stopped?: boolean }).stopped).toBe(true);
    expect(after.isStreaming).toBe(false);

    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it('folds an in-progress tool-call process on stop (no row left spinning)', async () => {
    const { result } = await mountSettled();

    const hang = deferred<{ disconnected: boolean; aborted: boolean }>();
    mockSendStream.mockImplementation(async (...args: unknown[]) => {
      const onEvent = (args[3] as { onEvent: OnEvent }).onEvent;
      onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1' });
      // A started tool call with no result yet → toolCallProcesses entry with
      // isInProgress:true. Always-live tools (TaskOutput/WebFetch) render their
      // spinner off this flag regardless of isStreaming, so it must be folded.
      onEvent({
        event: 'tool_calls',
        tool_calls: [{ id: 'tc-1', name: 'TaskOutput', args: '{}' }],
        _eventId: 1,
      });
      return hang.promise;
    });

    let send: Promise<unknown> = Promise.resolve();
    await act(async () => {
      send = result.current.handleSendMessage('check on the subagent');
      await Promise.resolve();
      await Promise.resolve();
    });
    await waitFor(() => expect(result.current.isLoading).toBe(true));

    // Before stop: the process is in progress.
    const before = result.current.messages.find((m) => m.role === 'assistant') as AssistantMessage;
    const beforeProc = before.toolCallProcesses['tc-1'];
    expect(beforeProc?.isInProgress).toBe(true);

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // After stop: folded to complete so it stops spinning.
    const after = result.current.messages.find((m) => m.role === 'assistant') as AssistantMessage;
    const afterProc = after.toolCallProcesses['tc-1'];
    expect(afterProc?.isInProgress).toBe(false);
    expect(afterProc?.isComplete).toBe(true);

    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it('rereads the Claude plan once the cancel settles, since the aborted reader hears no run_end', async () => {
    const { result, queryClient } = await mountSettled();
    const { hang, send } = await startHangingSendWithReasoning(result);
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    await act(async () => {
      await result.current.stopWorkflow();
    });
    const keys = invalidate.mock.calls.map(([filters]) => JSON.stringify(filters?.queryKey));
    expect(keys).toContain(JSON.stringify(queryKeys.features.claudeCodeStatus()));
    expect(keys).toContain(JSON.stringify(queryKeys.features.claudeCodeComputers()));
    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it('double-click stop is idempotent (one cancel, no duplicate synthetic events)', async () => {
    const { result } = await mountSettled();
    const { hang, send } = await startHangingSendWithReasoning(result);

    await act(async () => {
      await result.current.stopWorkflow();
      await result.current.stopWorkflow(); // second click no-ops
    });

    // Only one reasoning process exists (no duplicate synthetic close appended).
    const after = result.current.messages.find((m) => m.role === 'assistant') as AssistantMessage;
    const procCount = Object.keys((after.reasoningProcesses as Record<string, unknown>) || {}).length;
    expect(procCount).toBe(1);
    // cancel fired exactly once despite two stop calls.
    expect(mockCancel).toHaveBeenCalledTimes(1);

    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it('cancel POST failing twice triggers one retry then an error toast', async () => {
    mockCancel
      .mockRejectedValueOnce(new Error('net'))
      .mockRejectedValueOnce(new Error('net again'));

    const { result } = await mountSettled();
    const { hang, send } = await startHangingSendWithReasoning(result);

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // Two attempts (original + one retry), then a destructive toast.
    expect(mockCancel).toHaveBeenCalledTimes(2);
    expect(toastMock).toHaveBeenCalledTimes(1);
    expect(toastMock).toHaveBeenCalledWith(
      expect.objectContaining({ variant: 'destructive', description: 'chatView:chat.stopFailed' }),
    );
    // Stop still cleared loading even though cancel failed.
    expect(result.current.isLoading).toBe(false);

    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it('warns when the cancel answered 200 but stopped nothing live', async () => {
    // The dangerous no-op: the run we named was gone (rewound row, stale id)
    // while the thread stayed busy. Nothing was stopped, yet the promise
    // resolved — and the teardown above already made the UI look stopped, so
    // silence here would leave the client claiming a stop that never happened
    // while the run keeps spending model and sandbox time.
    mockCancel.mockResolvedValue({
      cancelled: false,
      state: 'another_run_active',
      message: 'A run is active on this thread but the one to stop is gone.',
    });

    const { result } = await mountSettled();
    const { hang, send } = await startHangingSendWithReasoning(result);

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // One attempt: the POST succeeded, so there is nothing to retry.
    expect(mockCancel).toHaveBeenCalledTimes(1);
    expect(toastMock).toHaveBeenCalledWith(
      expect.objectContaining({ variant: 'destructive', description: 'chatView:chat.stopFailed' }),
    );

    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });
  });

  it.each(['already_finished', 'no_active_run'])(
    'stays quiet when a %s cancel had nothing to stop',
    async (state) => {
      // Both mean the turn was already over — the user got what they asked
      // for. Warning here would fire on every stop that races its own
      // teardown, which is the common case, and train the toast to be ignored.
      mockCancel.mockResolvedValue({ cancelled: false, state, message: 'nothing to cancel' });

      const { result } = await mountSettled();
      const { hang, send } = await startHangingSendWithReasoning(result);

      await act(async () => {
        await result.current.stopWorkflow();
      });

      expect(toastMock).not.toHaveBeenCalled();

      hang.resolve({ disconnected: false, aborted: true });
      await act(async () => { await send.catch(() => undefined); });
    },
  );

  it('an aborted stream is swallowed — no error banner, no double cleanup', async () => {
    const { result } = await mountSettled();
    const { hang, send } = await startHangingSendWithReasoning(result);

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // Simulate the real api returning the aborted marker for the hung send.
    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await send.catch(() => undefined); });

    expect(result.current.messageError).toBeNull();
    expect(result.current.isLoading).toBe(false);
    // cancel still fired exactly once (the aborted-send finally did not re-run it).
    expect(mockCancel).toHaveBeenCalledTimes(1);
  });

  it('stop during a reconnect aborts the reconnect reader and skips its cleanup', async () => {
    // Mount-effect reconnect: status says reconnectable and the reconnect
    // stream hangs, so we can press stop while the reader is mid-reconnect.
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', active_tasks: [] });

    const hang = deferred<{ disconnected: boolean; aborted: boolean }>();
    let reconnectSignal: AbortSignal | undefined;
    mockReconnect.mockImplementation(async (...args: unknown[]) => {
      // reconnectToWorkflowStream(threadId, runId, lastEventId, onEvent, signal)
      reconnectSignal = args[4] as AbortSignal;
      const onEvent = args[3] as OnEvent;
      onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1' });
      onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'reasoning_signal', content: 'start' });
      onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'reasoning', content: 'resuming...' });
      onEvent({ event: 'caught_up' });
      return hang.promise;
    });

    const { result } = await mountSettled();

    // Mount effect kicks off the reconnect. The first streamed event proves the
    // stream is live, so the "Reconnecting…" spinner clears even while the run
    // keeps streaming — isLoading (the stop button) stays on.
    await waitFor(() => expect(result.current.isLoading).toBe(true));
    expect(result.current.isReconnecting).toBe(false);
    // The reconnect reader was handed a live, un-aborted signal (the fix:
    // without it, stopWorkflow's abort would be a no-op during reconnect).
    expect(reconnectSignal).toBeDefined();
    expect(reconnectSignal?.aborted).toBe(false);

    await act(async () => {
      await result.current.stopWorkflow();
    });

    // Stop aborted the reconnect reader and cleared loading.
    expect(reconnectSignal?.aborted).toBe(true);
    expect(result.current.isLoading).toBe(false);
    expect(mockCancel).toHaveBeenCalledTimes(1);

    // Resolve the hung reader as aborted; the reconnect finally must NOT re-run
    // cleanupAfterStreamEnd (wasStoppedRef guard) — no error banner, no re-toggle.
    hang.resolve({ disconnected: false, aborted: true });
    await act(async () => { await Promise.resolve(); await Promise.resolve(); });
    expect(result.current.messageError).toBeNull();
    expect(result.current.isLoading).toBe(false);
    expect(result.current.isReconnecting).toBe(false);
  });

  it('a reconnect after a prior stop runs to completion (resets the stale stop flag)', async () => {
    // Regression: stopWorkflow sets wasStoppedRef=true and it is only reset on a
    // new send/resume/steer — NOT on a reconnect. Switching to a live thread B
    // after stopping thread A drives reconnectToStream with a stale true flag,
    // which (before the fix) bailed the legitimate reconnect and left isLoading
    // stuck. reconnectToStream must reset the flag on entry.
    let ws = 'ws-a';
    let tid = 'th-a';
    // Thread A is not reconnectable; thread B is live.
    mockStatus.mockImplementation(async (t: string) =>
      t === 'th-b'
        ? { can_reconnect: true, status: 'running', active_tasks: [] }
        : { can_reconnect: false, status: 'completed' },
    );
    // Thread B's reconnect streams content and completes normally (not aborted).
    mockReconnect.mockImplementation(async (...args: unknown[]) => {
      const onEvent = args[3] as OnEvent;
      onEvent({ event: 'metadata', thread_id: 'th-b', run_id: 'run-b' });
      onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'text', content: 'resumed content' });
      return { disconnected: false, aborted: false };
    });

    const { result, rerender } = renderHookWithProviders(() => useChatMessages(ws, tid));

    // Stop on thread A with no active turn → sets wasStoppedRef=true (else branch).
    await act(async () => {
      await result.current.stopWorkflow();
    });
    // Second arg is the run id captured at stop entry (null — none latched).
    expect(mockCancel).toHaveBeenCalledWith('th-a', null);

    // Switch to live thread B → mount effect fires reconnectToStream.
    ws = 'ws-b';
    tid = 'th-b';
    await act(async () => {
      rerender();
      await Promise.resolve();
    });

    await waitFor(() => expect(mockReconnect).toHaveBeenCalled());
    // The reconnect must complete (NOT bail on the stale flag): loading clears
    // and the resumed bubble is not left streaming forever.
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    const bubble = result.current.messages.find(
      (m) => m.role === 'assistant' && (m as AssistantMessage).isStreaming,
    );
    expect(bubble).toBeUndefined();
    expect(result.current.messageError).toBeNull();
  });
});

describe('useChatMessages — stopWorkflow gives the user\'s steers back', () => {
  // The stop takes the user's unread steers back from the run and the cancel
  // answer lists them (`returned_steers`), each once under its request key.
  // They go back to the composer, and the bubbles that showed them waiting go.
  beforeEach(() => {
    vi.clearAllMocks();
  });

  interface SendOpts { onEvent: OnEvent; requestKey: string; steerOnly?: boolean; signal?: AbortSignal | null }

  /** A running turn the test can feed, and steers it accepts. */
  async function runningTurnWithSteers(texts: string[]) {
    let main: OnEvent = () => {};
    mockSendStream.mockImplementation(async (_msg: string, _ws: string, _tid: string | null, opts: SendOpts) => {
      if (opts.steerOnly) {
        opts.onEvent({ event: 'steering_accepted', position: 1 });
        return { disconnected: false };
      }
      main = opts.onEvent;
      opts.onEvent({ event: 'metadata', thread_id: 'th-stop', run_id: 'run-1' });
      return new Promise((resolve) => {
        opts.signal?.addEventListener('abort', () => resolve({ disconnected: false, aborted: true }), { once: true });
      });
    });
    const view = await mountSettled();
    await act(async () => {
      void view.result.current.handleSendMessage('analyze AAPL');
      await Promise.resolve();
    });
    await waitFor(() => expect(view.result.current.isLoading).toBe(true));
    for (const text of texts) {
      await act(async () => {
        await view.result.current.handleSendMessage(text);
      });
    }
    const keys = mockSendStream.mock.calls.slice(1).map((c) => (c[3] as SendOpts).requestKey);
    return { ...view, keys, feed: (e: Record<string, unknown>) => act(async () => { main(e); }) };
  }

  const userTexts = (result: { current: ReturnType<typeof useChatMessages> }) =>
    result.current.messages.filter((m) => m.role === 'user').map((m) => m.content);

  it('gives a steer back with the cards it was sent with', async () => {
    const card = { widget_type: 'chat.mcp_app', widget_id: 'w1', label: 'Draw', captured_at: '', text: 'note', data: {} };
    const { result, keys } = await runningTurnWithSteers(['Which year?']);
    mockCancel.mockResolvedValue({ cancelled: true, returned_steers: [
      { content: 'Which year?', request_key: keys[0], widget_contexts: [card] },
    ] });
    await act(async () => { await result.current.stopWorkflow(); });
    expect(result.current.returnedSteering).toBe('Which year?');
    expect(result.current.returnedDraft?.widgetSnapshots).toEqual([card]);
    expect(userTexts(result)).toEqual(['analyze AAPL']);
  });

  it('records a side chat receipt when the primary stream confirms a disconnected steer', async () => {
    const { result, feed } = await runningTurnWithSteers([]);
    mockSendStream.mockResolvedValueOnce({ disconnected: true });
    await act(async () => {
      await result.current.handleSendMessage('more', null, null, {
        draft: { text: 'more', commands: [], files: [], mentions: [{
          kind: 'chip', source: 'side-chat', parentId: 'th-stop', sideId: 'aside',
          label: 'Aside', snippet: 'Read turn 1', bookmark: 'first', throughTurn: 1, after: null,
        }] },
      });
    });
    const key = (mockSendStream.mock.calls.at(-1)?.[3] as SendOpts).requestKey;
    expect(lastShared('th-stop', 'aside')).toBeNull();
    await feed({ event: 'steering_delivered', messages: [{ content: 'more', request_key: key }] });
    expect(lastShared('th-stop', 'aside')).toBe('first');
    forgetShared('th-stop', 'aside');
  });

  it.each([
    ['saved', false], ['queued', false], ['unreadable', false],
    ['saved', true], ['queued', true], ['unreadable', true],
  ] as const)('restores a stopped chip for resend (%s, reset: %s)', async (storage, reset) => {
    const queued = storage === 'queued';
    const { result } = await runningTurnWithSteers([]);
    const chip = {
      kind: 'chip' as const, source: 'side-chat' as const, parentId: 'th-stop', sideId: 'aside',
      label: 'Aside', snippet: 'Private exchange', bookmark: 'first', throughTurn: 1, after: null,
    };
    const after = reset ? 'old' : null;
    if (reset) onSideChatAccepted('th-stop', {
      text: 'Previous', commands: [], files: [], mentions: [{ ...chip, bookmark: 'old' }],
    })!(0, 'previous');
    const original = Object.getOwnPropertyDescriptor(navigator, 'locks');
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const request = vi.fn(async (_name: string, _options: unknown, run: () => void) => {
      await gate;
      run();
    });
    if (queued) Object.defineProperty(navigator, 'locks', { configurable: true, value: { request } });
    const unlock = async () => {
      if (!queued) return;
      release();
      await Promise.all(request.mock.results.map((r) => r.value));
      if (original) Object.defineProperty(navigator, 'locks', original);
      else Reflect.deleteProperty(navigator, 'locks');
    };
    const content = 'More\n\n<details>\n<summary>[Side chat · Aside]</summary>\n\n```\nPrivate exchange\n```\n</details>';
    try {
      await act(async () => {
        await result.current.handleSendMessage(content, null, null, {
          draft: { text: 'More', commands: [], files: [], mentions: [{ ...chip, after, reset, branch: 0 }] },
        });
      });
      const key = (mockSendStream.mock.calls.at(-1)?.[3] as SendOpts).requestKey;
      expect(lastShared('th-stop', 'aside')).toBe(queued ? after : 'first');
      mockCancel.mockResolvedValue({ cancelled: true, returned_steers: [
        { content: 'First' }, { content, request_key: key }, { content: 'Last' },
      ] });
      // The write succeeded. Only the read that restores the chip fails.
      const read = userLocalStorage.getItem;
      const blocked = vi.spyOn(userLocalStorage, 'getItem');
      let missed = false;
      try {
        if (storage === 'unreadable') blocked.mockImplementation((key) => {
          if (!missed && key === 'side-chat:shares:th-stop') {
            missed = true;
            return null;
          }
          return read(key);
        });
        await act(async () => { await result.current.stopWorkflow(); });
        expect(missed).toBe(storage === 'unreadable');
      } finally {
        blocked.mockRestore();
      }
      expect(lastShared('th-stop', 'aside')).toBe(after);
      // What the box sends again: its files are staged once more by then.
      const draft = { ...result.current.returnedDraft!, files: [] };
      expect(draft.text).toBe('First\nMore\nLast');
      expect(result.current.returnedSteering).toBeNull();
      expect(draft.mentions).toMatchObject([{ source: 'side-chat', snippet: 'Private exchange' }]);
      await unlock();
      if (reset) onSideChatAccepted('th-stop', {
        ...draft, mentions: [{ ...chip, after, reset, branch: 0, bookmark: 'stale' }],
      })!(1, 'stale-key');
      expect(lastShared('th-stop', 'aside')).toBe(after);
      onSideChatAccepted('th-stop', draft)!(1, 'new-key', false);
      expect(lastShared('th-stop', 'aside')).toBe('first');
    } finally {
      await unlock();
      forgetShared('th-stop', 'aside');
    }
  });

  it('rolls back only the side chat ranges a stop returns, preserving delivered ones', async () => {
    const { result, feed } = await runningTurnWithSteers([]);
    const share = async (turn: number) => {
      const text = `Read turn ${turn}`;
      const content = `${text}\n\n<details>\n<summary>[Side chat · Aside]</summary>\n\n\`\`\`\n${text}\n\`\`\`\n</details>`;
      await act(async () => {
        await result.current.handleSendMessage(content, null, null, {
          draft: { text, commands: [], files: [], mentions: [{
            kind: 'chip', source: 'side-chat', parentId: 'th-stop', sideId: 'aside',
            label: 'Aside', snippet: text, bookmark: `shared-${turn}`, throughTurn: turn,
            after: lastShared('th-stop', 'aside'),
          }] },
        });
      });
      return { content, request_key: (mockSendStream.mock.calls.at(-1)?.[3] as SendOpts).requestKey };
    };
    try {
      const first = await share(1);
      await feed({ event: 'steering_delivered', messages: [first] });
      const second = await share(2);
      const third = await share(3);
      expect(lastShared('th-stop', 'aside')).toBe('shared-3');
      mockCancel.mockResolvedValue({ cancelled: true, returned_steers: [first, second, third] });
      await act(async () => { await result.current.stopWorkflow(); });
      expect(result.current.returnedSteering).toBeNull();
      expect(result.current.returnedDraft).toMatchObject({
        text: 'Read turn 2\nRead turn 3',
        mentions: [{ bookmark: 'shared-2' }, { bookmark: 'shared-3' }],
      });
      expect(lastShared('th-stop', 'aside')).toBe('shared-1');
    } finally {
      forgetShared('th-stop', 'aside');
    }
  });

  it('puts each returned steer in the composer once, by its key, and removes its bubble', async () => {
    const { result, keys } = await runningTurnWithSteers(['steer one', 'steer two']);
    expect(userTexts(result)).toEqual(['analyze AAPL', 'steer one', 'steer two']);
    mockCancel.mockResolvedValue({
      cancelled: true,
      message: 'ok',
      returned_steers: [
        { content: 'steer one', request_key: keys[0], timestamp: 1 },
        { content: 'steer one', request_key: keys[0], timestamp: 1 },
        { content: 'steer two', request_key: keys[1], timestamp: 2 },
      ],
    });

    await act(async () => {
      await result.current.stopWorkflow();
    });

    expect(result.current.returnedSteering).toBe('steer one\nsteer two');
    expect(userTexts(result)).toEqual(['analyze AAPL']);
  });

  it('gives back a steer from elsewhere it has no bubble for, and one with no key by its words', async () => {
    const { result } = await runningTurnWithSteers(['steer one']);
    mockCancel.mockResolvedValue({
      cancelled: true,
      message: 'ok',
      returned_steers: [
        { content: 'from another tab', request_key: 'rk-other' },
        { content: 'steer one', request_key: null },
      ],
    });

    await act(async () => {
      await result.current.stopWorkflow();
    });

    expect(result.current.returnedSteering).toBe('from another tab\nsteer one');
    expect(userTexts(result)).toEqual(['analyze AAPL']);
  });

  it('keeps a steer the run delivered after all, and does not give it back', async () => {
    const { result, keys, feed } = await runningTurnWithSteers(['steer one', 'steer two']);
    await feed({ event: 'steering_delivered', messages: [{ content: 'steer one', request_key: keys[0] }] });
    mockCancel.mockResolvedValue({
      cancelled: true,
      message: 'ok',
      returned_steers: [
        { content: 'steer one', request_key: keys[0] },
        { content: 'steer two', request_key: keys[1] },
      ],
    });

    await act(async () => {
      await result.current.stopWorkflow();
    });

    expect(result.current.returnedSteering).toBe('steer two');
    expect(userTexts(result)).toEqual(['analyze AAPL', 'steer one']);
    expect(result.current.messages.find((m) => m.content === 'steer one')).toMatchObject({ steeringDelivered: true });
  });

  it('sends a returned steer again under a new key, the server keeping its old one spent', async () => {
    const { result, keys } = await runningTurnWithSteers(['steer one']);
    mockCancel.mockResolvedValue({
      cancelled: true,
      message: 'ok',
      returned_steers: [{ content: 'steer one', request_key: keys[0] }],
    });
    await act(async () => {
      await result.current.stopWorkflow();
    });
    expect(result.current.isLoading).toBe(false);

    mockSendStream.mockClear();
    mockSendStream.mockResolvedValue({ disconnected: false });
    await act(async () => {
      await result.current.handleSendMessage('steer one');
    });
    expect(mockSendStream).toHaveBeenCalledTimes(1);
    const resend = mockSendStream.mock.calls[0][3] as SendOpts;
    expect(resend.steerOnly).toBeFalsy();
    expect(resend.requestKey).not.toBe(keys[0]);
  });

  it('gives back the note of a returned steer carrying comments, and says the comments wait again', async () => {
    const { result, keys } = await runningTurnWithSteers(['steer one']);
    const heard: unknown[] = [];
    const stop = result.current.watchCommentSends((_comments: unknown, outcome: unknown) => { heard.push(outcome); });
    mockCancel.mockResolvedValue({
      cancelled: true,
      message: 'ok',
      returned_steers: [{
        content: 'my note',
        request_key: keys[0],
        artifact_comments: {
          note: 'my note',
          reading: 'chat',
          comments: [{ comment_id: 'c1', artifact_id: 'a1', workspace_id: 'ws', number: 3, path: 'r.html', anchor_label: 'x', excerpt: 'y' }],
        },
      }],
    });
    await act(async () => {
      await result.current.stopWorkflow();
    });
    stop();

    expect(result.current.returnedSteering).toBe('my note');
    expect(heard).toContain('returned');
  });

  it('leaves the composer alone when the stop returns no steers', async () => {
    const { result } = await runningTurnWithSteers([]);
    mockCancel.mockResolvedValue({ cancelled: true, message: 'ok' });
    await act(async () => {
      await result.current.stopWorkflow();
    });
    expect(result.current.returnedSteering).toBeNull();
  });
});
