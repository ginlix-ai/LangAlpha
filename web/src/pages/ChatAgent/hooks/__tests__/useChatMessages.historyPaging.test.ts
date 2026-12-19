/**
 * A paged thread opens on its newest turns, so the first bubble on screen is
 * not turn 0. Every turn-addressed action has to use the turn's own index
 * (stamped from the replay), never its position in the loaded transcript.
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
  getStoredThreadId: vi.fn().mockReturnValue('thread-1'),
  setStoredThreadId: vi.fn(),
  removeStoredThreadId: vi.fn(),
}));

vi.mock('../../session/stream/mainEventHandlers', async (importOriginal) =>
  (await import('./chatHookHarness')).mainHandlersMockModule(await importOriginal()));

vi.mock('../../session/subagents/liveEventHandlers', async (importOriginal) =>
  (await import('./chatHookHarness')).subagentHandlersMockModule(await importOriginal()));

vi.mock('../../session/streamRefs', async (importOriginal) =>
  (await import('./chatHookHarness')).streamRefsMockModule(await importOriginal()));

// History handlers stay REAL: the replay has to build (and stamp) the bubbles.
vi.mock('../../utils/api', async () => (await import('./chatHookHarness')).apiMockModule());

import {
  sendChatMessageStream,
  fetchThreadTurns,
  replayThreadHistory,
  getWorkflowStatus,
  reconnectToWorkflowStream,
} from '../../utils/api';
import { useChatMessages } from '../useChatMessages';
import { HISTORY_PAGE_TURNS, type PageBudget } from '../../session/history/pageBudget';
import { scrollMemory } from '@/lib/scrollMemory';
import { settleMountEffect } from './chatHookHarness';

const mockSendStream = sendChatMessageStream as Mock;
const mockFetchTurns = fetchThreadTurns as Mock;
const mockReplay = replayThreadHistory as Mock;
const mockStatus = getWorkflowStatus as Mock;
const mockReconnect = reconnectToWorkflowStream as Mock;

type Emit = (e: Record<string, unknown>) => void;

/** Replay events for turns [from, to], each a user message and a reply. */
function turnEvents(from: number, to: number): Record<string, unknown>[] {
  const out: Record<string, unknown>[] = [];
  for (let k = from; k <= to; k++) {
    out.push({ event: 'user_message', turn_index: k, content: `question ${k}`, run_id: `run-${k}` });
    out.push({
      event: 'message_chunk', turn_index: k, role: 'assistant', content_type: 'text', content: `answer ${k}`,
    });
  }
  return out;
}

/** A paged replay: the page header, then the turns, then replay_done. */
function pageOf(from: number, to: number, hasMore: boolean, threadId = 'thread-1') {
  return [
    { event: 'history_page', first_turn_index: from, has_more: hasMore },
    ...turnEvents(from, to),
    { event: 'replay_done', thread_id: threadId },
  ];
}

type PageRequest = { page?: PageBudget; beforeTurn?: number; signal?: AbortSignal };

/**
 * A thread whose newest turn is `latest()`, served the way the backend pages
 * it: the newest `page.limit` turns, or the `page.limit` turns before `beforeTurn`.
 */
function threadOf(latest: () => number) {
  return async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
    const end = req.beforeTurn === undefined ? latest() : req.beforeTurn - 1;
    const from = Math.max(0, end - (req.page?.limit ?? end + 1) + 1);
    for (const item of pageOf(from, end, from > 0, tid)) onEvent(item);
  };
}

/** One model call's usage, as the stream and the replay report it. */
function call(input: number, output: number, extra: Record<string, unknown> = {}) {
  return {
    event: 'context_window', action: 'token_usage', signal: 'complete',
    input_tokens: input, output_tokens: output, total_tokens: input + output, threshold: 1000, ...extra,
  };
}

/** threadOf, with each turn's reply followed by its call: 10k in, k out. */
function threadWithCallsOf(latest: () => number) {
  const serve = threadOf(latest);
  return (tid: string, onEvent: Emit, req: PageRequest = {}) => serve(tid, (e) => {
    onEvent(e);
    const k = e.turn_index as number;
    if (e.event === 'message_chunk') onEvent(call(10 * k, k, { turn_index: k }));
  }, req);
}

/** A promise the test opens by hand. */
function gate() {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { opened, open };
}

function ids(messages: Array<{ id: string }>): string[] {
  return messages.map((m) => m.id);
}

function replayWith(items: Record<string, unknown>[]) {
  return async (_tid: string, onEvent: Emit) => {
    for (const item of items) onEvent(item);
  };
}

/** /turns as the backend serves it: every turn of the thread, by turn_index. */
function allTurns(count: number) {
  return {
    turns: Array.from({ length: count }, (_, k) => ({
      turn_index: k,
      edit_checkpoint_id: k === 0 ? null : `edit-cp-${k}`,
      regenerate_checkpoint_id: `regen-cp-${k}`,
    })),
    retry_checkpoint_id: `regen-cp-${count - 1}`,
  };
}

async function mountOnPage(from: number, to: number, hasMore: boolean) {
  mockReplay.mockImplementation(replayWith(pageOf(from, to, hasMore)));
  const hook = renderHookWithProviders(() => useChatMessages('ws-test'));
  await settleMountEffect();
  await waitFor(() => expect(hook.result.current.isLoadingHistory).toBe(false));
  return hook;
}

function lastForkOpts(): Record<string, unknown> {
  const call = mockSendStream.mock.calls.at(-1)!;
  return call[3] as Record<string, unknown>;
}

describe('useChatMessages – absolute turn index on a paged transcript', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockStatus.mockResolvedValue({ can_reconnect: false, status: 'completed', latest_turn_index: 80 });
    mockFetchTurns.mockResolvedValue(allTurns(81));
    mockSendStream.mockResolvedValue({ disconnected: false });
  });

  it('regenerating turn 80 forks turn 80 when the loaded history starts at turn 75', async () => {
    const { result } = await mountOnPage(75, 80, true);
    expect(result.current.messages.map((m) => m.id)).toContain('history-assistant-80');

    await act(async () => {
      await result.current.handleRegenerate('history-assistant-80');
    });

    expect(result.current.messageError).toBeNull();
    const opts = lastForkOpts();
    expect(opts.forkFromTurn).toBe(80);
    expect(opts.checkpointId).toBe('regen-cp-80');
  });

  it('editing turn 80 forks from turn 80 when the loaded history starts at turn 75', async () => {
    const { result } = await mountOnPage(75, 80, true);

    await act(async () => {
      await result.current.handleEditMessage('history-user-80', 'changed');
    });

    expect(result.current.messageError).toBeNull();
    const opts = lastForkOpts();
    expect(opts.forkFromTurn).toBe(80);
    expect(opts.checkpointId).toBe('edit-cp-80');
  });

  it('regenerating a turn from a page loaded above the transcript forks that turn', async () => {
    mockReplay.mockImplementation(threadOf(() => 80));
    const { result } = renderHookWithProviders(() => useChatMessages('ws-test'));
    await settleMountEffect();
    await waitFor(() => expect(result.current.olderHistory.snapshot.status).toBe('idle'));
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.messages[0].id).toBe('history-user-41');

    await act(async () => {
      await result.current.handleRegenerate('history-assistant-50');
    });
    expect(lastForkOpts().forkFromTurn).toBe(50);
    expect(lastForkOpts().checkpointId).toBe('regen-cp-50');
  });

  it('matches /turns by turn_index, not by position, when the list has gaps', async () => {
    mockFetchTurns.mockResolvedValue({
      turns: [
        { turn_index: 3, edit_checkpoint_id: 'edit-cp-3', regenerate_checkpoint_id: 'regen-cp-3' },
        { turn_index: 77, edit_checkpoint_id: 'edit-cp-77', regenerate_checkpoint_id: 'regen-cp-77' },
      ],
    });
    const { result } = await mountOnPage(75, 80, true);

    await act(async () => {
      await result.current.handleRegenerate('history-assistant-77');
    });
    expect(lastForkOpts().checkpointId).toBe('regen-cp-77');
    expect(lastForkOpts().forkFromTurn).toBe(77);
  });

  it('edits a turn with no checkpoint from the next entry, keeping its own turn', async () => {
    mockFetchTurns.mockResolvedValue({
      turns: [
        { turn_index: 75, edit_checkpoint_id: 'edit-cp-75', regenerate_checkpoint_id: 'regen-cp-75' },
        { turn_index: 77, edit_checkpoint_id: 'edit-cp-77', regenerate_checkpoint_id: 'regen-cp-77' },
      ],
    });
    const { result } = await mountOnPage(75, 80, true);

    await act(async () => {
      await result.current.handleEditMessage('history-user-76', 'changed');
    });
    expect(result.current.messageError).toBeNull();
    expect(lastForkOpts().checkpointId).toBe('edit-cp-77');
    expect(lastForkOpts().forkFromTurn).toBe(76);
  });
});

describe('useChatMessages – paging older history', () => {
  let latest = 80;

  beforeEach(() => {
    vi.clearAllMocks();
    latest = 80;
    mockStatus.mockImplementation(async () => ({ can_reconnect: false, status: 'completed', latest_turn_index: latest }));
    mockFetchTurns.mockResolvedValue(allTurns(81));
    mockSendStream.mockResolvedValue({ disconnected: false });
    mockReplay.mockImplementation(threadOf(() => latest));
  });

  async function mount(threadId?: () => string) {
    const hook = renderHookWithProviders(() => useChatMessages('ws-test', threadId?.()));
    await settleMountEffect();
    await waitFor(() => expect(hook.result.current.isLoadingHistory).toBe(false));
    return hook;
  }

  function olderCalls() {
    return mockReplay.mock.calls.filter((call) => (call[2] as PageRequest | undefined)?.beforeTurn !== undefined);
  }

  it('opens on the newest page and puts each older page above it, keeping every bubble', async () => {
    const { result } = await mount();
    // A page of turns, which the bytes may stop sooner, at least what fills
    // jsdom's 768px desktop screen.
    expect(mockReplay.mock.calls[0][2]).toEqual({ page: { limit: HISTORY_PAGE_TURNS, maxBytes: 3_000_000, minTurns: 5 } });
    expect(result.current.messages[0].id).toBe('history-user-61');
    expect(result.current.olderHistory.snapshot.status).toBe('idle');
    const newest = ids(result.current.messages);

    await act(async () => {
      await result.current.olderHistory.load();
    });
    const request = olderCalls()[0][2] as PageRequest;
    expect(request).toMatchObject({ beforeTurn: 61, page: { limit: HISTORY_PAGE_TURNS, maxBytes: 3_000_000, minTurns: 5 } });
    expect(request.signal).toBeInstanceOf(AbortSignal);
    const afterOne = ids(result.current.messages);
    expect(afterOne.slice(0, 2)).toEqual(['history-user-41', 'history-assistant-41']);
    expect(afterOne.slice(-newest.length)).toEqual(newest);
    expect(result.current.olderHistory.snapshot.status).toBe('idle');

    await act(async () => {
      await result.current.olderHistory.load();
      await result.current.olderHistory.load();
      await result.current.olderHistory.load();
    });
    // 21..40, then 1..20, then 0 alone: the start of the thread ends paging.
    expect(olderCalls().map((call) => (call[2] as PageRequest).beforeTurn)).toEqual([61, 41, 21, 1]);
    expect(result.current.messages[0].id).toBe('history-user-0');
    expect(result.current.olderHistory.snapshot.status).toBe('end');
    expect(ids(result.current.messages).slice(-afterOne.length)).toEqual(afterOne);
  });

  it('a later send still opens the next turn after paging', async () => {
    const { result } = await mount();
    await act(async () => {
      await result.current.olderHistory.load();
    });
    await act(async () => {
      await result.current.handleSendMessage('next question');
    });
    const sent = result.current.messages.filter((m) => !m.id.startsWith('history-'));
    expect(sent.map((m) => ('turnIndex' in m ? m.turnIndex : undefined))).toEqual([81, 81]);
  });

  it('a reload after paging asks for every loaded turn, so nothing on screen goes', async () => {
    const { result } = await mount();
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.messages[0].id).toBe('history-user-41');

    // Two turns finished elsewhere; the reactivation check reloads the thread.
    latest = 82;
    await act(async () => {
      await result.current.reconnectIfStaleRun();
    });
    await waitFor(() => expect(result.current.messages.some((m) => m.id === 'history-user-82')).toBe(true));
    const reload = mockReplay.mock.calls.at(-1)![2] as PageRequest;
    expect(reload.beforeTurn).toBeUndefined();
    expect(reload.page!.limit).toBeGreaterThanOrEqual(82 - 41 + 1);
    expect(result.current.messages[0].id).not.toBe('history-user-61');
    expect(result.current.messages.some((m) => m.id === 'history-user-41')).toBe(true);
    expect(result.current.olderHistory.snapshot.status).toBe('idle');

    // The next reload reaches back to turn 41 again, not to where the last
    // one's margin started: the transcript keeps its start.
    const start = result.current.messages[0].id;
    latest = 83;
    await act(async () => {
      await result.current.reconnectIfStaleRun();
    });
    await waitFor(() => expect(result.current.messages.some((m) => m.id === 'history-user-83')).toBe(true));
    // Delivered whole, whatever its bytes: the floor is the reach.
    expect(mockReplay.mock.calls.at(-1)![2]).toMatchObject({ page: { limit: 83 - 41 + 1 + 5, minTurns: 83 - 41 + 1 + 5 } });
    expect(result.current.messages[0].id).toBe(start);
  });

  it('a reload drops an older page still on its way', async () => {
    const { result } = await mount();
    const late = gate();
    let pageSignal: AbortSignal | undefined;
    const serve = threadOf(() => latest);
    mockReplay.mockImplementation(async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
      if (req.beforeTurn !== undefined) {
        pageSignal = req.signal;
        await late.opened;
      }
      return serve(tid, onEvent, req);
    });

    let page!: Promise<void>;
    act(() => {
      page = result.current.olderHistory.load();
    });
    await waitFor(() => expect(result.current.olderHistory.snapshot.status).toBe('loading'));

    latest = 81;
    await act(async () => {
      await result.current.reconnectIfStaleRun();
    });
    await waitFor(() => expect(result.current.messages.some((m) => m.id === 'history-user-81')).toBe(true));
    expect(pageSignal?.aborted).toBe(true);

    late.open();
    await act(async () => {
      await page;
    });
    expect(result.current.messages.some((m) => m.id === 'history-user-41')).toBe(false);
    // The reload still covers the page that was on screen, 61 onward.
    expect(result.current.messages.some((m) => m.id === 'history-user-61')).toBe(true);
    expect(result.current.olderHistory.snapshot.status).toBe('idle');
  });

  it('a thread switch drops an older page still on its way', async () => {
    let threadId = 'thread-1';
    const { result, rerender } = await mount(() => threadId);
    const late = gate();
    const serve = threadOf(() => latest);
    mockReplay.mockImplementation(async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
      if (req.beforeTurn !== undefined) await late.opened;
      return serve(tid, onEvent, req);
    });

    let page!: Promise<void>;
    act(() => {
      page = result.current.olderHistory.load();
    });
    await waitFor(() => expect(result.current.olderHistory.snapshot.status).toBe('loading'));

    threadId = 'thread-2';
    rerender();
    await settleMountEffect();
    await waitFor(() => expect(result.current.isLoadingHistory).toBe(false));
    const opened = ids(result.current.messages);

    late.open();
    await act(async () => {
      await page;
    });
    expect(ids(result.current.messages)).toEqual(opened);
    expect(result.current.messages.some((m) => m.id === 'history-user-41')).toBe(false);
    expect(result.current.olderHistory.snapshot.status).toBe('idle');
  });

  it('a thread switch starts the new thread on its own token totals', async () => {
    const counts: Record<string, { input_tokens: number; output_tokens: number }> = {
      'thread-1': { input_tokens: 500, output_tokens: 10 },
      'thread-2': { input_tokens: 200, output_tokens: 20 },
    };
    const serveStatus = async (tid: string) => ({
      can_reconnect: false, status: 'completed', latest_turn_index: latest, token_totals: counts[tid],
    });
    mockStatus.mockImplementation(serveStatus);
    let threadId = 'thread-1';
    const { result, rerender } = await mount(() => threadId);
    expect(result.current.tokenUsage).toMatchObject({ totalInput: 500, totalOutput: 10 });

    const status = gate();
    mockStatus.mockImplementationOnce(async (tid: string) => {
      await status.opened;
      return serveStatus(tid);
    });
    threadId = 'thread-2';
    rerender();
    await settleMountEffect();
    // Nothing of the thread left behind shows while the new one loads.
    expect(result.current.tokenUsage).toBeNull();

    status.open();
    await waitFor(() => expect(result.current.isLoadingHistory).toBe(false));
    expect(result.current.tokenUsage).toMatchObject({ totalInput: 200, totalOutput: 20 });

    // Back on the first thread, its own count again.
    threadId = 'thread-1';
    rerender();
    await settleMountEffect();
    await waitFor(() => expect(result.current.tokenUsage).toMatchObject({ totalInput: 500, totalOutput: 10 }));
  });

  it('the token totals are the server count, whatever paging and reloads replay', async () => {
    let counted = { input_tokens: 9000, output_tokens: 700 };
    mockStatus.mockImplementation(async () => ({
      can_reconnect: false, status: 'completed', latest_turn_index: latest, token_totals: counted,
    }));
    mockReplay.mockImplementation(threadWithCallsOf(() => latest));
    const { result } = await mount();
    // The window is the newest call's, turn 80's.
    const opened = {
      totalInput: 9000, totalOutput: 700, totalCached: null, fromServer: true,
      lastInput: 800, lastCached: null, total: 880, threshold: 1000, contextLimit: null,
    };
    expect(result.current.tokenUsage).toEqual(opened);

    await act(async () => {
      await result.current.olderHistory.load();
      await result.current.olderHistory.load();
    });
    expect(result.current.messages[0].id).toBe('history-user-21');
    expect(result.current.tokenUsage).toEqual(opened);

    // Two turns finished elsewhere. The reload replays every loaded turn's
    // calls again, and the totals are the new count all the same.
    latest = 82;
    counted = { input_tokens: 10_640, output_tokens: 862 };
    await act(async () => {
      await result.current.reconnectIfStaleRun();
    });
    await waitFor(() => expect(result.current.messages.some((m) => m.id === 'history-user-82')).toBe(true));
    expect(result.current.tokenUsage).toEqual({
      totalInput: 10_640, totalOutput: 862, totalCached: null, fromServer: true,
      lastInput: 820, lastCached: null, total: 902, threshold: 1000, contextLimit: null,
    });
  });

  it('with no server count, the totals sum the calls the view loads, once each', async () => {
    // A /status whose count read failed, or a backend that predates it.
    mockReplay.mockImplementation(threadWithCallsOf(() => latest));
    const { result } = await mount();
    // Each turn k makes one call of 10k in and k out; the newest page is 61 to 80.
    const sum = (from: number, to: number) => ((from + to) * (to - from + 1)) / 2;
    expect(result.current.tokenUsage).toMatchObject({
      totalInput: 10 * sum(61, 80), totalOutput: sum(61, 80), fromServer: false,
    });

    await act(async () => {
      await result.current.olderHistory.load();
      await result.current.olderHistory.load();
    });
    expect(result.current.messages[0].id).toBe('history-user-21');
    expect(result.current.tokenUsage).toMatchObject({ totalInput: 10 * sum(21, 80), totalOutput: sum(21, 80) });

    // A reload replays every loaded turn again, with a margin above them, and
    // still counts each call once.
    latest = 82;
    await act(async () => {
      await result.current.reconnectIfStaleRun();
    });
    await waitFor(() => expect(result.current.messages.some((m) => m.id === 'history-user-82')).toBe(true));
    const first = Number(result.current.messages[0].id.replace('history-user-', ''));
    expect(first).toBeLessThanOrEqual(21);
    expect(result.current.tokenUsage).toMatchObject({ totalInput: 10 * sum(first, 82), totalOutput: sum(first, 82) });
  });

  it('a live turn adds its calls on top, and the next count holds them once', async () => {
    let counted = { input_tokens: 9000, output_tokens: 700 };
    mockStatus.mockImplementation(async () => ({
      can_reconnect: false, status: 'completed', latest_turn_index: latest, token_totals: counted,
    }));
    const { result } = await mount();
    mockSendStream.mockImplementation(async (...args: unknown[]) => {
      const { onEvent } = args[3] as { onEvent: Emit };
      onEvent(call(400, 40));
      onEvent(call(500, 50));
      return { disconnected: false };
    });
    await act(async () => {
      await result.current.handleSendMessage('next question');
    });
    expect(result.current.tokenUsage).toMatchObject({
      totalInput: 9900, totalOutput: 790, lastInput: 500, total: 550,
    });

    // The turn's row has landed, and another turn finished elsewhere: the
    // next load reads a count holding both, and adds nothing to it.
    latest = 82;
    counted = { input_tokens: 9900 + 1200, output_tokens: 790 + 60 };
    await act(async () => {
      await result.current.reconnectIfStaleRun();
    });
    await waitFor(() => expect(result.current.messages.some((m) => m.id === 'history-user-82')).toBe(true));
    expect(result.current.tokenUsage).toMatchObject({ totalInput: 11_100, totalOutput: 850 });
  });

  it('a settled turn shows the count its closing frame carries, with no reload', async () => {
    mockStatus.mockImplementation(async () => ({
      can_reconnect: false, status: 'completed', latest_turn_index: latest,
      token_totals: { input_tokens: 9000, output_tokens: 700 },
    }));
    const { result } = await mount();
    const replays = mockReplay.mock.calls.length;
    // The count holds calls the stream never reported onto the totals, such
    // as a compaction's summary, so it beats the live sum.
    mockSendStream.mockImplementation(async (...args: unknown[]) => {
      const { onEvent } = args[3] as { onEvent: Emit };
      onEvent(call(400, 40));
      onEvent(call(500, 50));
      onEvent({
        event: 'run_end', thread_id: 'thread-1', run_id: 'run-81', outcome: 'completed',
        token_totals: { input_tokens: 12_500, output_tokens: 920 },
      });
      return { disconnected: false };
    });
    await act(async () => {
      await result.current.handleSendMessage('next question');
    });
    expect(result.current.tokenUsage).toEqual({
      totalInput: 12_500, totalOutput: 920, totalCached: null, fromServer: true,
      lastInput: 500, lastCached: null, total: 550, threshold: 1000, contextLimit: null,
    });
    expect(mockReplay.mock.calls.length).toBe(replays);
  });

  it('a load that rejoins a live run adds its calls to a count that leaves it out', async () => {
    mockStatus.mockImplementation(async () => ({
      can_reconnect: true, status: 'running', run_id: 'run-live', latest_turn_index: latest,
      active_tasks: [], token_totals: { input_tokens: 9000, output_tokens: 700 },
    }));
    mockReplay.mockImplementation(threadWithCallsOf(() => latest));
    // The rejoin replays the run's stream from its start.
    mockReconnect.mockImplementation(async (...args: unknown[]) => {
      const onEvent = args[3] as Emit;
      onEvent(call(400, 40));
      onEvent(call(500, 50));
      return { disconnected: false, aborted: false };
    });
    const { result } = renderHookWithProviders(() => useChatMessages('ws-test'));
    await waitFor(() => expect(mockReconnect).toHaveBeenCalled());
    await settleMountEffect();
    expect(mockReconnect.mock.calls[0][1]).toBe('run-live');
    await waitFor(() => expect(result.current.tokenUsage).toMatchObject({
      totalInput: 9900, totalOutput: 790, lastInput: 500, total: 550,
    }));
  });

  it('a return to a thread left mid-way reaches back to the oldest page it had loaded', async () => {
    let threadId = 'thread-1';
    const { result, rerender } = await mount(() => threadId);
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.messages[0].id).toBe('history-user-41');
    // Left mid-way: useChatScroll keeps a pixel offset for the thread.
    scrollMemory.set('thread:thread-1', 1200);
    try {
      threadId = 'thread-2';
      rerender();
      await settleMountEffect();
      await waitFor(() => expect(result.current.isLoadingHistory).toBe(false));
      threadId = 'thread-1';
      rerender();
      await settleMountEffect();
      // The offset is measured from turn 41 down, so the page starts there
      // again, with no margin above it.
      await waitFor(() => expect(result.current.messages[0]?.id).toBe('history-user-41'));
      expect(mockReplay.mock.calls.at(-1)![2]).toMatchObject({ page: { limit: 80 - 41 + 1, minTurns: 80 - 41 + 1 } });

      // Left at the bottom: the newest page is enough.
      scrollMemory.set('thread:thread-1', 'bottom');
      threadId = 'thread-2';
      rerender();
      await settleMountEffect();
      await waitFor(() => expect(result.current.isLoadingHistory).toBe(false));
      threadId = 'thread-1';
      rerender();
      await settleMountEffect();
      await waitFor(() => expect(result.current.messages[0]?.id).toBe('history-user-61'));
    } finally {
      scrollMemory.forget('thread:thread-1');
    }
  });

  it('asks for one older page at a time', async () => {
    const { result } = await mount();
    const late = gate();
    const serve = threadOf(() => latest);
    mockReplay.mockImplementation(async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
      if (req.beforeTurn !== undefined) await late.opened;
      return serve(tid, onEvent, req);
    });

    let first!: Promise<void>;
    let second!: Promise<void>;
    act(() => {
      first = result.current.olderHistory.load();
      second = result.current.olderHistory.load();
    });
    late.open();
    await act(async () => {
      await Promise.all([first, second]);
    });
    expect(olderCalls()).toHaveLength(1);
    expect(result.current.messages.filter((m) => m.id === 'history-user-41')).toHaveLength(1);
  });

  it('keeps a live bubble where it is when an older page lands', async () => {
    const { result } = await mount();
    let finishStream!: () => void;
    mockSendStream.mockImplementation(() => new Promise((resolve) => {
      finishStream = () => resolve({ disconnected: false });
    }));
    act(() => {
      void result.current.handleSendMessage('live question');
    });
    await waitFor(() => expect(result.current.messages.some((m) => !m.id.startsWith('history-'))).toBe(true));
    const tail = ids(result.current.messages).slice(-2);

    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(ids(result.current.messages).slice(-2)).toEqual(tail);
    expect(result.current.messages[0].id).toBe('history-user-41');

    await act(async () => {
      finishStream();
    });
  });

  it('lands an older page that was on its way when a turn was sent', async () => {
    const { result } = await mount();
    const late = gate();
    const serve = threadOf(() => latest);
    mockReplay.mockImplementation(async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
      if (req.beforeTurn !== undefined) await late.opened;
      return serve(tid, onEvent, req);
    });
    let page!: Promise<void>;
    act(() => {
      page = result.current.olderHistory.load();
    });
    await waitFor(() => expect(result.current.olderHistory.snapshot.status).toBe('loading'));

    let finishStream!: () => void;
    mockSendStream.mockImplementation(() => new Promise((resolve) => {
      finishStream = () => resolve({ disconnected: false });
    }));
    act(() => {
      void result.current.handleSendMessage('live question');
    });
    await waitFor(() => expect(result.current.messages.some((m) => !m.id.startsWith('history-'))).toBe(true));
    const tail = ids(result.current.messages).slice(-2);

    late.open();
    await act(async () => {
      await page;
    });
    // The page the send found on its way is the one that lands: no second ask.
    expect(olderCalls()).toHaveLength(1);
    expect(result.current.messages[0].id).toBe('history-user-41');
    expect(ids(result.current.messages).slice(-2)).toEqual(tail);
    expect(result.current.olderHistory.snapshot.status).toBe('idle');

    await act(async () => {
      finishStream();
    });
  });

  it('holds the top while a fork cuts the transcript, dropping the page on its way', async () => {
    const { result } = await mount();
    const late = gate();
    let pageSignal: AbortSignal | undefined;
    const serve = threadOf(() => latest);
    mockReplay.mockImplementation(async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
      if (req.beforeTurn !== undefined) {
        pageSignal = req.signal;
        await late.opened;
      }
      return serve(tid, onEvent, req);
    });
    let page!: Promise<void>;
    act(() => {
      page = result.current.olderHistory.load();
    });
    await waitFor(() => expect(result.current.olderHistory.snapshot.status).toBe('loading'));

    // The fork cuts first, then reads the checkpoint it forks from.
    const checkpoints = gate();
    mockFetchTurns.mockImplementation(async () => {
      await checkpoints.opened;
      return allTurns(81);
    });
    let fork!: Promise<void>;
    act(() => {
      fork = result.current.handleRegenerate('history-assistant-70');
    });
    await waitFor(() => expect(result.current.olderHistory.snapshot.status).toBe('held'));
    expect(pageSignal?.aborted).toBe(true);
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(olderCalls()).toHaveLength(1);

    checkpoints.open();
    await act(async () => {
      await fork;
    });
    expect(lastForkOpts().forkFromTurn).toBe(70);
    expect(result.current.olderHistory.snapshot.status).toBe('idle');

    late.open();
    await act(async () => {
      await page;
    });
    expect(result.current.messages.some((m) => m.id === 'history-user-41')).toBe(false);
  });

  it('lets paging go on after a fork whose checkpoint read failed', async () => {
    const { result } = await mount();
    mockFetchTurns.mockRejectedValue(new Error('network down'));
    await act(async () => {
      await result.current.handleRegenerate('history-assistant-70');
    });
    expect(result.current.messageError).toBe('chatView:chat.requestFailed');
    expect(result.current.olderHistory.snapshot.status).toBe('idle');
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.messages[0].id).toBe('history-user-41');
  });

  it('a page that cannot start before the one it extends ends paging', async () => {
    const { result } = await mount();
    const serve = threadOf(() => latest);
    mockReplay.mockImplementation(async (tid: string, onEvent: Emit, req: PageRequest = {}) => {
      if (req.beforeTurn === undefined) return serve(tid, onEvent, req);
      // A misbehaving page: claims more but starts where the last one did.
      onEvent({ event: 'history_page', first_turn_index: req.beforeTurn, has_more: true });
      onEvent({ event: 'replay_done', thread_id: 'thread-1' });
    });
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.olderHistory.snapshot.status).toBe('end');
  });

  it('an unpaged replay is the whole thread, with nothing more to load', async () => {
    mockReplay.mockImplementation(replayWith([...turnEvents(0, 3), { event: 'replay_done', thread_id: 'thread-1' }]));
    latest = 3;
    const { result } = await mount();
    expect(result.current.messages[0].id).toBe('history-user-0');
    expect(result.current.olderHistory.snapshot.status).toBe('end');
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(olderCalls()).toHaveLength(0);
  });

  it('a failed older page offers a retry and keeps the transcript', async () => {
    const { result } = await mount();
    const before = ids(result.current.messages);
    const serve = threadOf(() => latest);
    mockReplay.mockImplementationOnce(async () => {
      throw new Error('network');
    });
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.olderHistory.snapshot.status).toBe('failed');
    expect(ids(result.current.messages)).toEqual(before);

    mockReplay.mockImplementation(serve);
    await act(async () => {
      await result.current.olderHistory.load();
    });
    expect(result.current.olderHistory.snapshot.status).toBe('idle');
    expect(result.current.messages[0].id).toBe('history-user-41');
  });
});
