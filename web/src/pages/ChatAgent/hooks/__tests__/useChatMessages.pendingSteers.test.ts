/**
 * The steers a run left waiting on the server (`pending_steers` on the status)
 * have no other record until a turn reads them, so each load draws them as
 * queued bubbles. A bubble this view already shows under a listed key becomes
 * the status's copy rather than a second one, and during a live run they go
 * below the reply it is writing, since the run reads them after it.
 *
 * Real hook internals; only the api module (the transport) is mocked.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';
import { act, waitFor } from '@testing-library/react';
import { renderHookWithProviders } from '@/test/utils';
import { settleMountEffect, threadStatus } from './chatHookHarness';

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

import { cancelWorkflow, getWorkflowStatus, reconnectToWorkflowStream, replayThreadHistory, sendChatMessageStream, sendSteerNow, takeBackSteer } from '../../utils/api';
import { useChatMessages } from '../useChatMessages';
import type { MessageRecord } from '../utils/types';

const mockStatus = getWorkflowStatus as Mock;
const mockReconnect = reconnectToWorkflowStream as Mock;
const mockReplay = replayThreadHistory as Mock;
const mockSendStream = sendChatMessageStream as Mock;

type Emit = (e: Record<string, unknown>) => void;

const chunk = (content: string, extra: Record<string, unknown> = {}) => ({
  event: 'message_chunk', role: 'assistant', agent: 'main', content_type: 'text', content, ...extra,
});

const flush = () => new Promise((r) => setTimeout(r, 0));

/** Turns 0 and 1 as the replay has them. */
const twoTurns = async (_tid: string, onEvent: Emit) => {
  onEvent({ event: 'user_message', turn_index: 0, content: 'question 0', run_id: 'run-0' });
  onEvent({ ...chunk('answer 0'), turn_index: 0 });
  onEvent({ event: 'user_message', turn_index: 1, content: 'question 1', run_id: 'run-1' });
  onEvent({ ...chunk('answer 1'), turn_index: 1 });
  onEvent({ event: 'replay_done', thread_id: 'th-1' });
};

async function mount(status: ReturnType<typeof threadStatus>) {
  mockReplay.mockImplementation(twoTurns);
  mockStatus.mockResolvedValue(status);
  const hook = renderHookWithProviders(() => useChatMessages('ws', 'th-1'));
  await settleMountEffect();
  await waitFor(() => expect(hook.result.current.isLoadingHistory).toBe(false));
  return hook;
}

type Hook = Awaited<ReturnType<typeof mount>>;

const messages = (hook: Hook) => hook.result.current.liveMessages.get() as MessageRecord[];

/** Each message as role and words, in screen order. */
const transcript = (hook: Hook) => messages(hook).map((m) => `${m.role}: ${String(m.content ?? '')}`);

const steerBubbles = (hook: Hook) => messages(hook).filter((m) => m.role === 'user' && m.steering);

const waiting = [
  { content: 'also check MSFT', request_key: 'rk-1', timestamp: 1_700_000_000 },
  { content: 'and GOOG', request_key: 'rk-2', timestamp: 1_700_000_001 },
];

describe('useChatMessages — pending_steers on the status', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('draws the steers an ended run left as queued bubbles under its latest turn, oldest first', async () => {
    const hook = await mount(threadStatus({
      can_reconnect: false, status: 'error', latest_turn_index: 1, pending_steers: waiting,
    }));

    await waitFor(() => expect(steerBubbles(hook)).toHaveLength(2));
    expect(transcript(hook)).toEqual([
      'user: question 0', 'assistant: answer 0', 'user: question 1', 'assistant: answer 1',
      'user: also check MSFT', 'user: and GOOG',
    ]);
    const [first, second] = steerBubbles(hook);
    expect(first).toMatchObject({
      id: 'pending-steer-rk-1', isHistory: true, steering: true, requestKey: 'rk-1', turnIndex: 1,
    });
    expect(first.timestamp).toEqual(new Date(1_700_000_000 * 1000));
    expect(second).toMatchObject({ id: 'pending-steer-rk-2', requestKey: 'rk-2', turnIndex: 1 });
  });

  it('draws the cards one was sent with', async () => {
    const card = { widget_type: 'chat.mcp_app', widget_id: 'w1', label: 'Draw', captured_at: '', text: 'note', data: {} };
    const hook = await mount(threadStatus({
      can_reconnect: false, status: 'error', latest_turn_index: 1,
      pending_steers: [{ content: '', request_key: 'rk-1', widget_contexts: [card] }],
    }));

    await waitFor(() => expect(steerBubbles(hook)).toHaveLength(1));
    expect(steerBubbles(hook)[0].widgetSnapshots).toEqual([card]);
  });

  it('skips an entry with no words', async () => {
    const hook = await mount(threadStatus({
      can_reconnect: false, status: 'error', latest_turn_index: 1,
      pending_steers: [{ content: '', request_key: 'rk-0' }, waiting[0]],
    }));

    await waitFor(() => expect(steerBubbles(hook)).toHaveLength(1));
    expect(steerBubbles(hook)[0].requestKey).toBe('rk-1');
  });

  it('puts them below the reply a live run is writing, not above it', async () => {
    mockReconnect.mockImplementation((_tid: string, _rid: string, _cursor: unknown, onEvent: Emit, signal: AbortSignal) =>
      new Promise((resolve) => {
        onEvent({ ...chunk('writing the reply'), turn_index: 1, _eventId: 1 });
        onEvent({ event: 'caught_up' });
        signal.addEventListener('abort', () => resolve({ disconnected: false, aborted: true }), { once: true });
      }));
    mockReplay.mockImplementation(async (_tid: string, onEvent: Emit) => {
      onEvent({ event: 'user_message', turn_index: 0, content: 'question 0', run_id: 'run-0' });
      onEvent({ ...chunk('answer 0'), turn_index: 0 });
      onEvent({ event: 'user_message', turn_index: 1, content: 'question 1', run_id: 'run-1' });
      onEvent({ event: 'replay_done', thread_id: 'th-1' });
    });
    mockStatus.mockResolvedValue(threadStatus({
      can_reconnect: true, status: 'running', run_id: 'run-1', latest_turn_index: 1, pending_steers: [waiting[0]],
    }));
    const hook = renderHookWithProviders(() => useChatMessages('ws', 'th-1'));
    await settleMountEffect();
    await waitFor(() => expect(mockReconnect).toHaveBeenCalled());
    await waitFor(() => expect(transcript(hook)).toContain('assistant: writing the reply'));

    const order = transcript(hook);
    expect(order.indexOf('user: also check MSFT')).toBeGreaterThan(order.indexOf('assistant: writing the reply'));
    expect(steerBubbles(hook)).toHaveLength(1);
    hook.unmount();
  });

  it('turns this view\'s own copy of a listed steer into the status\'s, and draws no second one', async () => {
    const hook = await mount(threadStatus({ can_reconnect: false, status: 'completed', latest_turn_index: 1 }));
    let steerKey = '';
    let finishTurn: (r: unknown) => void = () => {};
    mockSendStream.mockImplementation(async (_msg: string, _ws: string, _tid: string | null,
      opts: { onEvent: Emit; requestKey: string; steerOnly?: boolean }) => {
      if (opts.steerOnly) {
        steerKey = opts.requestKey;
        opts.onEvent({ event: 'steering_accepted', position: 1 });
        return { disconnected: false };
      }
      opts.onEvent({ event: 'metadata', thread_id: 'th-1', run_id: 'run-2', _eventId: 1 });
      return new Promise((resolve) => { finishTurn = resolve; });
    });
    await act(async () => {
      void hook.result.current.handleSendMessage('question 2');
      await flush();
    });
    await waitFor(() => expect(hook.result.current.isLoading).toBe(true));
    await act(async () => {
      await hook.result.current.handleSendMessage('also check MSFT');
    });
    expect(steerKey).not.toBe('');
    expect(steerBubbles(hook)).toHaveLength(1);
    expect(steerBubbles(hook)[0].isHistory).toBeFalsy();

    // The run errors before reading the steer; the server keeps it for the
    // next turn and the reload the dropped stream asks for lists it.
    mockStatus.mockResolvedValue(threadStatus({
      can_reconnect: false, status: 'error', latest_turn_index: 2,
      pending_steers: [{ content: 'also check MSFT', request_key: steerKey, timestamp: 1_700_000_000 }],
    }));
    const statusCalls = mockStatus.mock.calls.length;
    await act(async () => {
      finishTurn({ disconnected: true });
      await flush();
    });
    await waitFor(() => expect(mockStatus.mock.calls.length).toBeGreaterThan(statusCalls));
    await waitFor(() => expect(hook.result.current.isLoadingHistory).toBe(false));
    await waitFor(() => expect(steerBubbles(hook).every((m) => m.isHistory)).toBe(true));

    const copies = messages(hook).filter((m) => m.role === 'user' && m.content === 'also check MSFT');
    expect(copies).toHaveLength(1);
    expect(copies[0]).toMatchObject({ requestKey: steerKey, steering: true, isHistory: true });
  });

  describe('messages queued for after the turn', () => {
    const queued = { content: 'then GOOG', request_key: 'rk-q', timestamp: 1_699_999_999, next_turn: true };
    const listed = (hook: Hook) => hook.result.current.queuedTurns.map((q) => q.content);
    const withQueue = () => mount(threadStatus({
      can_reconnect: false, status: 'error', latest_turn_index: 1, pending_steers: [queued, waiting[0]],
    }));

    it('are listed apart from the transcript, which keeps the steers', async () => {
      const hook = await withQueue();
      await waitFor(() => expect(listed(hook)).toEqual(['then GOOG']));
      expect(steerBubbles(hook).map((m) => m.content)).toEqual(['also check MSFT']);
    });

    it('go back to the composer on Edit', async () => {
      const hook = await withQueue();
      (takeBackSteer as Mock).mockResolvedValueOnce(queued);
      await act(async () => { await hook.result.current.editQueued('rk-q'); });
      expect(listed(hook)).toEqual([]);
      expect(hook.result.current.returnedSteering).toBe('then GOOG');
    });

    it('leave the tray with nothing done when a turn or another tab already has them', async () => {
      const hook = await withQueue();
      (takeBackSteer as Mock).mockResolvedValueOnce(null);
      await act(async () => { await hook.result.current.editQueued('rk-q'); });
      expect(listed(hook)).toEqual([]);
      expect(hook.result.current.returnedSteering).toBeNull();
    });

    it('stay when the request to take them back fails', async () => {
      const hook = await withQueue();
      (takeBackSteer as Mock).mockRejectedValueOnce(new Error('offline'));
      await act(async () => { await hook.result.current.editQueued('rk-q').catch(() => {}); });
      expect(listed(hook)).toEqual(['then GOOG']);
    });

    it('are gone on Cancel, with nothing put in the composer', async () => {
      const hook = await withQueue();
      (takeBackSteer as Mock).mockResolvedValueOnce(queued);
      await act(async () => { await hook.result.current.cancelQueued('rk-q'); });
      expect(listed(hook)).toEqual([]);
      expect(hook.result.current.returnedSteering).toBeNull();
      expect(hook.result.current.returnedDraft).toBeNull();
    });

    it('join the transcript as a steer when sent now', async () => {
      const hook = await withQueue();
      (sendSteerNow as Mock).mockResolvedValueOnce(true);
      await act(async () => { await hook.result.current.sendQueuedNow('rk-q'); });
      expect(listed(hook)).toEqual([]);
      expect(steerBubbles(hook).at(-1)).toMatchObject({ content: 'then GOOG', requestKey: 'rk-q', steerAccepted: true });
    });

    /** A turn running in this tab, which answers a queued send as `answer`
     *  does. `turn` emits on its stream. */
    let turn: Emit = () => {};
    const running = async (answer: (emit: Emit) => { disconnected: boolean }) => {
      const hook = await mount(threadStatus({ can_reconnect: false, status: 'completed', latest_turn_index: 1 }));
      mockSendStream.mockImplementation(async (_msg: string, _ws: string, _tid: string | null,
        opts: { onEvent: Emit; steerOnly?: boolean; nextTurn?: boolean }) => {
        if (opts.steerOnly) {
          expect(opts.nextTurn).toBe(true);
          return answer(opts.onEvent);
        }
        turn = opts.onEvent;
        turn({ event: 'metadata', thread_id: 'th-1', run_id: 'run-2', _eventId: 1 });
        return new Promise(() => {});
      });
      await act(async () => {
        void hook.result.current.handleSendMessage('question 2');
        await flush();
      });
      await waitFor(() => expect(hook.result.current.isLoading).toBe(true));
      await act(async () => {
        await hook.result.current.handleSendMessage('then GOOG', null, null, { nextTurn: true });
      });
      return hook;
    };

    it('are listed as they are sent, and never drawn in the running turn', async () => {
      const hook = await running((emit) => {
        emit({ event: 'steering_accepted', position: 1, next_turn: true });
        return { disconnected: false };
      });
      expect(hook.result.current.queuedTurns).toMatchObject([{ content: 'then GOOG', heldAt: expect.any(Number) }]);
      expect(transcript(hook)).not.toContain('user: then GOOG');
    });

    const taken = (emit: Emit) => {
      emit({ event: 'steering_accepted', position: 1, next_turn: true });
      return { disconnected: false };
    };

    it('are two messages when they have the same words', async () => {
      const hook = await running(() => ({ disconnected: false }));
      mockSendStream.mockImplementation(() => new Promise(() => {}));
      await act(async () => {
        void hook.result.current.handleSendMessage('analyze', null, null, { nextTurn: true });
        void hook.result.current.handleSendMessage('analyze', null, null, { nextTurn: true });
        await flush();
      });
      expect(listed(hook)).toEqual(['analyze', 'analyze']);
    });

    it('are listed through a compaction of the running turn', async () => {
      const hook = await running(taken);
      act(() => hook.result.current.setIsCompacting('auto'));
      await act(async () => { await hook.result.current.handleSendMessage('and AMZN', null, null, { nextTurn: true }); });
      expect(listed(hook)).toEqual(['then GOOG', 'and AMZN']);
    });

    it('wait in order behind a file only this tab holds, through a compaction too', async () => {
      const hook = await running(taken);
      const file = (id: string) => [{ type: 'file', attachment_id: id, description: id }];
      await act(async () => { await hook.result.current.handleSendMessage('analyze', file('a'), null); });
      act(() => hook.result.current.setIsCompacting('summarize'));
      await act(async () => {
        await hook.result.current.handleSendMessage('analyze', file('b'), null, { nextTurn: true });
        await hook.result.current.handleSendMessage('analyze', file('c'), null, { nextTurn: true });
      });
      const parked = steerBubbles(hook);
      expect(parked.map((m) => m.content)).toEqual(['analyze', 'analyze', 'analyze']);
      expect(new Set(parked.map((m) => m.requestKey)).size).toBe(3);
    });

    it('settle as sent when the turn reads one before its own send answers', async () => {
      let fail: (e: Error) => void = () => {};
      const hook = await running(taken);
      mockSendStream.mockImplementation(() => new Promise((_, reject) => { fail = reject; }));
      await act(async () => {
        void hook.result.current.handleSendMessage('and AMZN', null, null, { nextTurn: true });
        await flush();
      });
      const { requestKey } = hook.result.current.queuedTurns.at(-1)!;
      await act(async () => {
        turn({ event: 'steering_delivered', messages: [{ content: 'and AMZN', request_key: requestKey }], _eventId: 2 });
        fail(new Error('dropped'));
        await flush();
      });
      expect(listed(hook)).toEqual(['then GOOG']);
      expect(transcript(hook).filter((m) => m === 'user: and AMZN')).toHaveLength(1);
      expect(hook.result.current.returnedSteering).toBeNull();
    });

    it('are a steer where the server queued nothing', async () => {
      const hook = await running((emit) => {
        emit({ event: 'steering_accepted', position: 1 });
        return { disconnected: false };
      });
      expect(listed(hook)).toEqual([]);
      expect(steerBubbles(hook).map((m) => m.content)).toEqual(['then GOOG']);
    });

    it('go back to the composer when the send ends with no answer', async () => {
      const hook = await running(() => ({ disconnected: false }));
      expect(listed(hook)).toEqual([]);
      expect(hook.result.current.returnedSteering).toBe('then GOOG');
    });

    it('keep their key when sent again after no answer, and only then', async () => {
      const hook = await running(taken);
      const keys: string[] = [];
      const send = async (text: string, status?: number) => {
        mockSendStream.mockImplementationOnce(async (_m: string, _w: string, _t: string | null, opts: { requestKey: string }) => {
          keys.push(opts.requestKey);
          throw Object.assign(new Error('lost'), status ? { status } : {});
        });
        await act(async () => { await hook.result.current.handleSendMessage(text, null, null, { nextTurn: true }); });
      };
      await send('no answer');
      await send('no answer');
      await send('refused', 422);
      await send('refused', 422);
      expect(keys[1]).toBe(keys[0]);
      expect(keys[3]).not.toBe(keys[2]);
    });

    it('come back from a stop in the order they were sent, among the steers', async () => {
      const hook = await running(taken);
      const [{ requestKey }] = hook.result.current.queuedTurns;
      (cancelWorkflow as Mock).mockResolvedValueOnce({
        cancelled: true, message: '',
        returned_steers: [{ content: 'then GOOG', request_key: requestKey, next_turn: true }, waiting[0]],
      });
      await act(async () => { await hook.result.current.stopWorkflow(); });
      expect(hook.result.current.returnedSteering).toMatch(/then GOOG\s+also check MSFT/);
    });

    it('are drawn once when the turn reads them before Send now answers', async () => {
      const hook = await running((emit) => {
        emit({ event: 'steering_accepted', position: 1, next_turn: true });
        return { disconnected: false };
      });
      const [{ requestKey }] = hook.result.current.queuedTurns;
      (sendSteerNow as Mock).mockImplementationOnce(async () => {
        turn({ event: 'steering_delivered', messages: [{ content: 'then GOOG', request_key: requestKey }], _eventId: 2 });
        return true;
      });
      await act(async () => { await hook.result.current.sendQueuedNow(requestKey); });
      expect(listed(hook)).toEqual([]);
      expect(transcript(hook).filter((m) => m === 'user: then GOOG')).toHaveLength(1);
      expect(steerBubbles(hook)).toEqual([]);
    });

    it('wait in the tray when they meet a turn this view had yet to see', async () => {
      const hook = await mount(threadStatus({ can_reconnect: false, status: 'completed', latest_turn_index: 1 }));
      const reads = mockStatus.mock.calls.length;
      mockSendStream.mockImplementation(async (_m: string, _w: string, _t: string | null, opts: { onEvent: Emit; requestKey: string }) => {
        mockStatus.mockResolvedValue(threadStatus({
          can_reconnect: false, status: 'completed', latest_turn_index: 1,
          pending_steers: [{ ...queued, request_key: opts.requestKey }],
        }));
        opts.onEvent({ event: 'steering_accepted', position: 1, next_turn: true });
        return { disconnected: false };
      });
      await act(async () => { await hook.result.current.handleSendMessage('then GOOG', null, null, { nextTurn: true }); });
      await waitFor(() => expect(mockStatus.mock.calls.length).toBeGreaterThan(reads));
      await waitFor(() => expect(hook.result.current.isLoadingHistory).toBe(false));
      expect(listed(hook)).toEqual(['then GOOG']);
      expect(transcript(hook)).toEqual(['user: question 0', 'assistant: answer 0', 'user: question 1', 'assistant: answer 1']);
    });

    it('go back to the composer when the server refuses them', async () => {
      const hook = await running(() => { throw Object.assign(new Error('nope'), { status: 422 }); });
      expect(listed(hook)).toEqual([]);
      expect(hook.result.current.returnedSteering).toBe('then GOOG');
      expect(hook.result.current.messageError).not.toBeNull();
    });
  });
});
