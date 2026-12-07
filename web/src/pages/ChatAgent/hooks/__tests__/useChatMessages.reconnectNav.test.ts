/**
 * Regression: cross-thread navigation must reconnect to the LANDED thread's
 * active run, not the prior thread's stale run.
 *
 * Within one SPA session the `useChatMessages` instance is reused as the user
 * navigates threads (e.g. clicking a hand-off card in a Chief of Staff thread to
 * jump into the running analyst thread). `currentRunIdRef` keeps the last stream's
 * run_id, and `lastEventIdRef` keeps its per-stream-key cursor. On the new
 * thread's load, the reconnect path must repoint at that thread's CURRENT run
 * (from `/status`) and rewind the cursor — otherwise it attaches to a dead key
 * `workflow:stream:{newThread}:{priorRun}`, receives zero live events, and the
 * turn only appears on a later refetch (the live-render bug this guards).
 *
 * We use the REAL hook internals and mock only the api module — the thread-load
 * reconnect path touches getWorkflowStatus / replayThreadHistory /
 * fetchThreadTurns / reconnectToWorkflowStream, none of which need real network.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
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

vi.mock('../../utils/api', async () => (await import('./chatHookHarness')).apiMockModule());

import { getWorkflowStatus, reconnectToWorkflowStream } from '../../utils/api';
import { useChatMessages } from '../useChatMessages';
import {
  RECONNECT_BACKLOG_QUIET_MS, RECONNECT_BACKLOG_CAP_MS,
} from '../../session/stream/lifecycle';
import type { AssistantMessage } from '@/types/chat';

/** Text rendered across the assistant bubbles, in segment order. */
function assistantText(messages: { role: string }[]): string {
  return (messages.filter((m) => m.role === 'assistant') as AssistantMessage[])
    .flatMap((m) => m.contentSegments ?? [])
    .map((seg) => (seg as { content?: string }).content ?? '')
    .join('');
}

/** One assistant text chunk on the main stream. */
const textChunk = (content: string) => ({
  event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'text', content,
});

const mockStatus = getWorkflowStatus as Mock;
const mockReconnect = reconnectToWorkflowStream as Mock;

describe('useChatMessages — cross-thread navigation reconnect', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("reconnect targets the landed thread's run, not the prior thread's stale run", async () => {
    // Thread A is live with run-A.
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-A', active_tasks: [] });

    let tid = 'th-A';
    const { rerender } = renderHookWithProviders(() => useChatMessages('ws', tid));

    // Thread A load reconnects to its own run, seeding currentRunIdRef with run-A.
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));
    expect(mockReconnect.mock.calls[0][0]).toBe('th-A');
    expect(mockReconnect.mock.calls[0][1]).toBe('run-A');
    // Let the thread-A reconnect's finally (cleanupAfterStreamEnd) reset
    // isStreamingRef so the thread-B load effect isn't blocked.
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });

    // Navigate to thread B — a DIFFERENT running dispatched run.
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-B', active_tasks: [] });
    tid = 'th-B';
    await act(async () => {
      rerender();
      await new Promise((r) => setTimeout(r, 0));
    });

    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(2));
    expect(mockReconnect.mock.calls[1][0]).toBe('th-B');
    expect(mockReconnect.mock.calls[1][1]).toBe('run-B'); // NOT the stale 'run-A'
    expect(mockReconnect.mock.calls[1][2]).toBeNull(); // fresh per-stream-key cursor
  });

  it('supersedes an in-flight stream on the prior thread so the navigated-to thread still loads', async () => {
    // Thread A's reconnect HANGS — it keeps streaming (isStreamingRef stays true).
    // This mimics a report-back streaming on the Chief of Staff thread when the user
    // clicks the dispatch card to jump into the running analyst thread. Before the
    // fix, the thread-load effect's isStreamingRef guard would skip thread B's
    // load and it would appear blank.
    let resolveA: (() => void) | undefined;
    mockReconnect.mockImplementationOnce(
      () =>
        new Promise<{ disconnected: boolean; aborted: boolean }>((res) => {
          resolveA = () => res({ disconnected: false, aborted: false });
        }),
    );
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-A', active_tasks: [] });

    let tid = 'th-A';
    const { rerender } = renderHookWithProviders(() => useChatMessages('ws', tid));

    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));
    expect(mockReconnect.mock.calls[0][1]).toBe('run-A');

    // Thread A is STILL streaming (its reconnect promise never resolved). Navigate
    // to thread B — its load must supersede A's stream and reconnect to run-B.
    mockReconnect.mockResolvedValue({ disconnected: false, aborted: false });
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-B', active_tasks: [] });
    tid = 'th-B';
    await act(async () => {
      rerender();
      await new Promise((r) => setTimeout(r, 0));
    });

    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(2));
    expect(mockReconnect.mock.calls[1][0]).toBe('th-B');
    expect(mockReconnect.mock.calls[1][1]).toBe('run-B');

    // Let the superseded stream unwind; its cleanup must be a no-op (it is no
    // longer the active stream), so thread B's state is left intact.
    resolveA?.();
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
    expect(mockReconnect).toHaveBeenCalledTimes(2);
  });

  it("a superseded reconnect unwinding does not clear the new thread's spinner", async () => {
    // Two reconnects that both HANG, so we can read isReconnecting across the
    // supersede. Thread A streams; navigating to B supersedes A and starts B's
    // own (still-pending) reconnect. When A's superseded reconnect finally
    // unwinds, its `finally` must NOT clear isReconnecting — that spinner now
    // belongs to B. Pre-fix the clear was unconditional and hid B's spinner.
    let resolveA: (() => void) | undefined;
    let resolveB: (() => void) | undefined;
    mockReconnect
      .mockImplementationOnce(
        () =>
          new Promise<{ disconnected: boolean; aborted: boolean }>((res) => {
            resolveA = () => res({ disconnected: false, aborted: false });
          }),
      )
      .mockImplementationOnce(
        () =>
          new Promise<{ disconnected: boolean; aborted: boolean }>((res) => {
            resolveB = () => res({ disconnected: false, aborted: false });
          }),
      );
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-A', active_tasks: [] });

    let tid = 'th-A';
    const { result, rerender } = renderHookWithProviders(() => useChatMessages('ws', tid));

    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));
    await waitFor(() => expect(result.current.isReconnecting).toBe(true));

    // Navigate to B while A still streams → supersede A, start B's reconnect.
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-B', active_tasks: [] });
    tid = 'th-B';
    await act(async () => {
      rerender();
      await new Promise((r) => setTimeout(r, 0));
    });
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(2));
    // B is reconnecting now (it set the spinner after the supersede cleared it).
    expect(result.current.isReconnecting).toBe(true);

    // A's superseded reconnect unwinds. Its finally is guarded by stillActive
    // (false post-supersede), so it must leave B's spinner on.
    await act(async () => {
      resolveA?.();
      await new Promise((r) => setTimeout(r, 0));
    });
    expect(result.current.isReconnecting).toBe(true);

    resolveB?.();
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
  });

  it('clears the "Reconnecting…" spinner once the live stream delivers events, while the run keeps streaming', async () => {
    // The analyst-jump bug: clicking a dispatch card lands on a still-streaming analyst
    // thread. Its reconnect reader stays open for the whole turn (it resolves
    // only when the run completes), so the spinner must clear as soon as events
    // arrive — not linger for the entire streaming duration even though tokens
    // are visibly flowing. isLoading (the stop button) stays on until the run
    // actually ends.
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-live', active_tasks: [] });

    let resolveStream: (() => void) | undefined;
    mockReconnect.mockImplementation((...args: unknown[]) => {
      const onEvent = args[3] as (e: Record<string, unknown>) => void;
      // Live tokens arrive, then the reader hangs — the turn is still in progress.
      onEvent({ event: 'metadata', thread_id: 'th-live', run_id: 'run-live' });
      onEvent({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'text', content: 'streaming…' });
      // The server marks where its replayed backlog ends; the client holds
      // events until then and applies them in one pass.
      onEvent({ event: 'caught_up' });
      return new Promise<{ disconnected: boolean; aborted: boolean }>((res) => {
        resolveStream = () => res({ disconnected: false, aborted: false });
      });
    });

    const { result } = renderHookWithProviders(() => useChatMessages('ws', 'th-live'));

    // Reconnect attaches and streams; the first event clears the spinner.
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));
    await waitFor(() => expect(result.current.isLoading).toBe(true));
    // Spinner is already off even though the reader is still open and streaming.
    expect(result.current.isReconnecting).toBe(false);

    // Let the turn finish; cleanup clears loading without re-stranding the spinner.
    resolveStream?.();
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });
    expect(result.current.isReconnecting).toBe(false);
    await waitFor(() => expect(result.current.isLoading).toBe(false));
  });

  it('holds the replayed backlog until caught_up, then paints it before the live tail', async () => {
    mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-live', active_tasks: [] });

    let emit: ((e: Record<string, unknown>) => void) | undefined;
    mockReconnect.mockImplementation((...args: unknown[]) => {
      emit = args[3] as (e: Record<string, unknown>) => void;
      emit({ event: 'metadata', thread_id: 'th-live', run_id: 'run-live' });
      emit(textChunk('already '));
      emit(textChunk('written'));
      return new Promise<{ disconnected: boolean; aborted: boolean }>(() => {});
    });

    const { result } = renderHookWithProviders(() => useChatMessages('ws', 'th-live'));
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));
    await act(async () => { await new Promise((r) => setTimeout(r, 0)); });

    // Backlog in flight: nothing rendered yet, spinner still on.
    expect(assistantText(result.current.messages)).toBe('');
    expect(result.current.isReconnecting).toBe(true);

    await act(async () => { emit?.({ event: 'caught_up' }); });
    expect(assistantText(result.current.messages)).toBe('already written');
    expect(result.current.isReconnecting).toBe(false);

    // The live tail streams through as it arrives, on the next frame.
    await act(async () => { emit?.(textChunk(' and live')); });
    await waitFor(() => expect(assistantText(result.current.liveMessages.get())).toBe('already written and live'));
  });

  it('a held event restarts the quiet window; the backlog paints once it goes quiet', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-live', active_tasks: [] });
      let emit: ((e: Record<string, unknown>) => void) | undefined;
      mockReconnect.mockImplementation((...args: unknown[]) => {
        emit = args[3] as (e: Record<string, unknown>) => void;
        emit({ event: 'metadata', thread_id: 'th-live', run_id: 'run-live' });
        emit(textChunk('older '));
        return new Promise<{ disconnected: boolean; aborted: boolean }>(() => {});
      });

      const { result } = renderHookWithProviders(() => useChatMessages('ws', 'th-live'));
      await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));

      // A second held event lands just before the first one's window closes:
      // the window restarts, so a slow replay is never cut in half.
      await act(async () => { vi.advanceTimersByTime(RECONNECT_BACKLOG_QUIET_MS - 200); });
      await act(async () => { emit?.(textChunk('server')); });
      await act(async () => { vi.advanceTimersByTime(RECONNECT_BACKLOG_QUIET_MS - 200); });
      expect(assistantText(result.current.messages)).toBe('');

      await act(async () => { vi.advanceTimersByTime(300); });
      expect(assistantText(result.current.messages)).toBe('older server');
      expect(result.current.isReconnecting).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });

  it('paints at the cap when held events keep the quiet window alive', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      mockStatus.mockResolvedValue({ can_reconnect: true, status: 'running', run_id: 'run-live', active_tasks: [] });
      let emit: ((e: Record<string, unknown>) => void) | undefined;
      mockReconnect.mockImplementation((...args: unknown[]) => {
        emit = args[3] as (e: Record<string, unknown>) => void;
        emit({ event: 'metadata', thread_id: 'th-live', run_id: 'run-live' });
        emit(textChunk('x'));
        return new Promise<{ disconnected: boolean; aborted: boolean }>(() => {});
      });

      const { result } = renderHookWithProviders(() => useChatMessages('ws', 'th-live'));
      await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));

      // A marker-less stream that keeps trickling would restart the window
      // forever; the cap ends the hold.
      for (let elapsed = 0; elapsed < RECONNECT_BACKLOG_CAP_MS; elapsed += 1000) {
        await act(async () => { vi.advanceTimersByTime(1000); });
        await act(async () => { emit?.(textChunk('x')); });
      }
      expect(assistantText(result.current.messages)).not.toBe('');
      expect(result.current.isReconnecting).toBe(false);
    } finally {
      vi.useRealTimers();
    }
  });
});
