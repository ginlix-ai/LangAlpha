/**
 * What continues a bubble (a reconnect after a dropped stream, a steering
 * continuation) belongs to its turn. A report-back run attaches on a bubble
 * with no stamped turn, since its turn is the one after the last the
 * transcript shows, so a steering continuation cannot copy a stamp off it: it
 * has to take the turn the transcript projects for it, or the count puts it on
 * the turn after.
 *
 * Real hook internals; only the api module (the transport) is mocked.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '@/test/utils';
import { settleMountEffect, threadStatus, captureWatchCalls } from './chatHookHarness';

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

import {
  getWorkflowStatus,
  getReportBackStatus,
  replayThreadHistory,
  reconnectToWorkflowStream,
  watchThread,
} from '../../utils/api';
import { useChatMessages } from '../useChatMessages';
import { focusTurnStep } from '../../components/chatView/focusTurn';
import { projectTurns } from '../../components/messageList/turnProjection';
import type { MessageRecord } from '../utils/types';

const mockStatus = getWorkflowStatus as Mock;
const mockReportBackStatus = getReportBackStatus as Mock;
const mockReplay = replayThreadHistory as Mock;
const mockReconnect = reconnectToWorkflowStream as Mock;
const mockWatch = watchThread as Mock;

type Emit = (e: Record<string, unknown>) => void;

/** Replay of turns 0..last, each a question and its answer. */
function historyThrough(last: number) {
  return async (_tid: string, onEvent: Emit) => {
    for (let k = 0; k <= last; k++) {
      onEvent({ event: 'user_message', turn_index: k, content: `question ${k}`, run_id: `run-${k}` });
      onEvent({
        event: 'message_chunk', turn_index: k, role: 'assistant', agent: 'main', content_type: 'text', content: `answer ${k}`,
      });
    }
    onEvent({ event: 'replay_done', thread_id: 'th-1' });
  };
}

/**
 * A per-run reader that delivers `frames` past the backlog marker, then holds
 * the socket open until its signal aborts, as the server does for a live run.
 */
function liveReader(frames: Record<string, unknown>[]) {
  return (_tid: string, _rid: string, _cursor: unknown, onEvent: Emit, signal: AbortSignal) =>
    new Promise((resolve) => {
      for (const frame of frames) onEvent(frame);
      onEvent({ event: 'caught_up' });
      const onAbort = () => resolve({ disconnected: false, aborted: true });
      if (signal.aborted) onAbort();
      else signal.addEventListener('abort', onAbort, { once: true });
    });
}

const chunk = (content: string) => ({ event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'text', content });

const flush = () => new Promise((r) => setTimeout(r, 0));

/** The turn the transcript projects for the assistant bubble showing `text`. */
function turnOfAnswer(messages: unknown[], text: string): number {
  const entry = projectTurns(messages as MessageRecord[]).find(
    (p) => p.message.role === 'assistant' && String(p.message.content ?? '').includes(text),
  );
  if (!entry || entry.turnIndex === null) throw new Error(`no assistant bubble shows ${text}`);
  return entry.turnIndex;
}

/** Turns 0..2 on screen, then a report-back run attached live on a bubble of its own. */
async function mountWithLiveReportBack(frames: Record<string, unknown>[], replay = historyThrough(2)) {
  mockReplay.mockImplementation(replay);
  mockStatus.mockResolvedValue(threadStatus({ pending_report_back: true, latest_turn_index: 2 }));
  mockReconnect.mockImplementation(liveReader(frames));
  const watchCalls = captureWatchCalls(mockWatch);

  const hook = renderHookWithProviders(() => useChatMessages('ws', 'th-1'));
  await waitFor(() => expect(mockWatch).toHaveBeenCalledTimes(1));
  await settleMountEffect();
  expect(turnOfAnswer(hook.result.current.messages, 'answer 2')).toBe(2);

  await act(async () => {
    void watchCalls[0].cb({ run_id: 'rb-run-1' });
    await flush();
  });
  await waitFor(() => expect(hook.result.current.isLoading).toBe(true));
  return hook;
}

describe('useChatMessages: a continued bubble keeps the turn it continues', () => {
  const visibility = { value: 'visible' };

  beforeEach(() => {
    vi.clearAllMocks();
    mockReportBackStatus.mockImplementation((...args: unknown[]) => mockStatus(...args));
    visibility.value = 'visible';
    Object.defineProperty(document, 'visibilityState', {
      configurable: true,
      get: () => visibility.value,
    });
  });

  it('a report-back that reconnects mid-run streams the rest of its turn onto the same turn', async () => {
    const { result } = await mountWithLiveReportBack([chunk('summary so far')]);
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('summary so far'));
    expect(turnOfAnswer(result.current.messages, 'summary so far')).toBe(3);

    // The tab is frozen and comes back while the run is still going: the reader
    // is dropped and the same run resumes from its cursor on the same bubble.
    mockStatus.mockImplementation(async () => {
      await new Promise((r) => setTimeout(r, 5));
      return threadStatus({ can_reconnect: true, status: 'running', run_id: 'rb-run-1', latest_turn_index: 3 });
    });
    mockReconnect.mockImplementation(liveReader([chunk('and the rest')]));
    await act(async () => {
      window.dispatchEvent(new Event('pagehide'));
      document.dispatchEvent(new Event('visibilitychange'));
      await flush();
    });
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(2));
    expect(mockReconnect.mock.calls[1][1]).toBe('rb-run-1');
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('and the rest'));

    expect(turnOfAnswer(result.current.messages, 'summary so far')).toBe(3);
    expect(turnOfAnswer(result.current.messages, 'and the rest')).toBe(3);
  });

  it('a report-back that attached while a reload read the thread resumes after what it has shown', async () => {
    mockReplay.mockImplementation(historyThrough(2));
    mockStatus.mockResolvedValue(threadStatus({ pending_report_back: true, latest_turn_index: 2 }));
    const watchCalls = captureWatchCalls(mockWatch);
    const { result } = renderHookWithProviders(() => useChatMessages('ws', 'th-1'));
    await waitFor(() => expect(mockWatch).toHaveBeenCalledTimes(1));
    await settleMountEffect();

    // The view is a turn behind, so it reloads, and the reload waits on its status read.
    const running = threadStatus({ pending_report_back: true, can_reconnect: true, status: 'running', run_id: 'rb-run-1', report_back_run_id: 'rb-run-1', latest_turn_index: 4 });
    let answerStatus!: () => void;
    mockStatus
      .mockResolvedValueOnce(threadStatus({ pending_report_back: true, latest_turn_index: 3 }))
      .mockImplementationOnce(() => new Promise((resolve) => { answerStatus = () => resolve(running); }))
      .mockResolvedValue(running);
    await act(async () => {
      await result.current.reconnectIfStaleRun();
      await flush();
    });
    await waitFor(() => expect(answerStatus).toBeTypeOf('function'));

    // Meanwhile the report-back attaches and shows its first words.
    let drop!: () => void;
    mockReconnect.mockImplementationOnce((_tid: string, _rid: string, _cursor: unknown, onEvent: Emit) => new Promise((resolve) => {
      drop = () => resolve({ disconnected: true, aborted: false });
      onEvent({ event: 'metadata', thread_id: 'th-1', run_id: 'rb-run-1', turn_index: 4, _eventId: 1 });
      onEvent({ ...chunk('summary so far'), _eventId: 2 });
      onEvent({ event: 'caught_up' });
    }));
    mockReconnect.mockImplementationOnce(liveReader([{ ...chunk(' and the rest'), _eventId: 3 }]));
    await act(async () => {
      void watchCalls[0].cb({ run_id: 'rb-run-1' });
      await flush();
    });
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(1));
    mockReplay.mockImplementation(historyThrough(3));
    await act(async () => {
      answerStatus();
      await flush();
    });
    await waitFor(() => expect(mockReplay).toHaveBeenCalledTimes(2));

    await act(async () => {
      drop();
      await flush();
    });
    await waitFor(() => expect(mockReconnect).toHaveBeenCalledTimes(2));
    expect(mockReconnect.mock.calls[1][2]).toBe(2);
    await waitFor(() => expect(result.current.messages.at(-1)?.content).toBe('summary so far and the rest'));
  });

  it('a drop inside a thought carries it on, with the summary that comes after', async () => {
    const thought = (content: string, extra = {}) => ({
      event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'reasoning_signal', content, ...extra,
    });
    const thoughts = (messages: unknown[]) =>
      (messages as MessageRecord[]).flatMap((m) => Object.values((m.reasoningProcesses ?? {}) as Record<string, Record<string, unknown>>));
    const { result } = await mountWithLiveReportBack([thought('start'), thought('progress', { tokens: 150 })]);
    await waitFor(() => expect(thoughts(result.current.messages)).toMatchObject([{ tokens: 150 }]));

    mockStatus.mockImplementation(async () => {
      await new Promise((r) => setTimeout(r, 5));
      return threadStatus({ can_reconnect: true, status: 'running', run_id: 'rb-run-1', latest_turn_index: 3 });
    });
    mockReconnect.mockImplementation(liveReader([
      thought('progress', { tokens: 850 }),
      { ...thought('Weighed both.'), content_type: 'reasoning' },
      thought('complete', { elapsed_ms: 9000 }),
      chunk('the answer'),
    ]));
    await act(async () => {
      window.dispatchEvent(new Event('pagehide'));
      document.dispatchEvent(new Event('visibilitychange'));
      await flush();
    });
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('the answer'));

    // Still the one thought, on the bubble it opened on.
    expect(thoughts(result.current.messages)).toMatchObject([
      { tokens: 850, content: 'Weighed both.', isReasoning: false, elapsedMs: 9000 },
    ]);
  });

  it.each([['stop', undefined], ['length', 'length']])('a drop just before the finish (%s) settles the bubble that holds the answer', async (finish, stopped) => {
    const cutCall = {
      event: 'tool_calls', role: 'assistant', agent: 'main', finish_reason: 'tool_calls', early_end: 'length',
      tool_calls: [{ id: 'c1', name: 'Write', args: {} }],
    };
    const { result } = await mountWithLiveReportBack([cutCall, chunk('the answer')]);
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('the answer'));

    mockStatus.mockImplementation(async () => {
      await new Promise((r) => setTimeout(r, 5));
      return threadStatus({ can_reconnect: true, status: 'running', run_id: 'rb-run-1', latest_turn_index: 3 });
    });
    mockReconnect.mockImplementation(async (_tid: string, _rid: string, _cursor: unknown, onEvent: Emit) => {
      onEvent({ ...chunk(''), finish_reason: finish });
      onEvent({ event: 'run_end', run_id: 'rb-run-1', status: 'completed' });
      return { disconnected: false, aborted: false };
    });
    await act(async () => {
      window.dispatchEvent(new Event('pagehide'));
      document.dispatchEvent(new Event('visibilitychange'));
      await flush();
    });
    await waitFor(() => expect(result.current.isLoading).toBe(false));

    const last = (result.current.messages as unknown as MessageRecord[]).at(-1);
    expect(last).toMatchObject({ content: 'the answer' });
    expect(last?.stopped).toBe(stopped);
  });

  it.each(['rb-run-1', 'previous', undefined])('checks the empty replay turn against the attached run (%s)', async (openRun) => {
    const replay = async (_tid: string, onEvent: Emit) => {
      await historyThrough(2)(_tid, (e) => { if (e.event !== 'replay_done') onEvent(e); });
      onEvent({ event: 'user_message', turn_index: 3, content: '', open_run_id: openRun });
      onEvent({ event: 'replay_done', thread_id: 'th-1' });
    };
    const { result } = await mountWithLiveReportBack([chunk('live answer')], replay);
    await waitFor(() => expect(result.current.messages.at(-1)?.content).toBe('live answer'));
    const reply = result.current.messages.at(-1);
    expect(reply).toMatchObject({ replayRunId: 'rb-run-1' });
    expect(reply?.role === 'assistant' && reply.turnIndex).toBe(openRun === 'rb-run-1' ? 3 : undefined);
  });

  it('links to a freshly attached report before history reloads', async () => {
    const { result } = await mountWithLiveReportBack([
      {
        event: 'metadata', thread_id: 'th-1', run_id: 'rb-run-1', turn_index: 3,
        report_source: { kind: 'analyst', thread_id: 'th-a', workspace_name: 'Earnings' },
      },
      chunk('live report'),
    ]);
    await waitFor(() => expect(result.current.messages.at(-1)?.content).toBe('live report'));
    const { messages } = result.current;
    expect(focusTurnStep(messages, 3, 'idle', 'rb-run-1')).toEqual({ kind: 'reveal', id: 'report-rb-run-1' });
    expect(focusTurnStep(messages, 3, 'idle', 'replaced')).toEqual({ kind: 'latest' });
  });

  it('a report-back in a view that missed a turn takes the turn the server admitted', async () => {
    // A channel message ran turn 3 on this thread; the report-back is turn 4.
    // The run's own stream names it, so nothing has to be counted.
    const { result } = await mountWithLiveReportBack([
      { event: 'metadata', thread_id: 'th-1', run_id: 'rb-run-1', turn_index: 4 },
      chunk('summary of the task'),
    ]);
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('summary of the task'));

    expect(turnOfAnswer(result.current.messages, 'summary of the task')).toBe(4);
    expect(result.current.messages.find((m) => m.content === 'summary of the task')).toMatchObject({ replayRunId: 'rb-run-1' });
  });

  it('a steering message another tab delivered to a report-back sits in the turn it steered', async () => {
    const { result } = await mountWithLiveReportBack([
      chunk('summary so far'),
      { event: 'steering_delivered', messages: [{ content: 'also cover margins', timestamp: 1_700_000_000 }] },
      chunk('covering margins'),
    ]);
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('covering margins'));

    const projected = projectTurns(result.current.messages as unknown as MessageRecord[]);
    const steering = projected.find((p) => p.message.role === 'user' && p.message.content === 'also cover margins');
    expect(steering?.turnIndex).toBe(3);
    expect(turnOfAnswer(result.current.messages, 'covering margins')).toBe(3);
  });

  it('a report-back after a turn whose steering continuation settled empty opens a turn of its own', async () => {
    // Turn 2 was steered, and the run ended before the continuation wrote
    // anything: the transcript ends on an empty history bubble of a settled run.
    const steeredEmpty = async (_tid: string, onEvent: Emit) => {
      for (let k = 0; k <= 2; k++) {
        onEvent({ event: 'user_message', turn_index: k, content: `question ${k}`, run_id: `run-${k}`, run_completed_at: '2026-10-09T12:00:00Z' });
        onEvent({
          event: 'message_chunk', turn_index: k, role: 'assistant', agent: 'main', content_type: 'text', content: `answer ${k}`,
        });
      }
      onEvent({ event: 'steering_delivered', turn_index: 2, messages: [{ content: 'also cover margins', timestamp: 1_700_000_000 }] });
      onEvent({ event: 'replay_done', thread_id: 'th-1' });
    };
    const { result } = await mountWithLiveReportBack([chunk('summary of the task')], steeredEmpty);
    await waitFor(() => expect(JSON.stringify(result.current.messages)).toContain('summary of the task'));

    expect(turnOfAnswer(result.current.messages, 'summary of the task')).toBe(3);
    expect(result.current.messages.some((m) => m.id === 'history-assistant-steering-2-1')).toBe(true);
  });
});
