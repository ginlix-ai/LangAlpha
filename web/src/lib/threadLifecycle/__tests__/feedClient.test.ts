/**
 * Generation-guard lock for the feed's reconnect loop: auth churn
 * (stop → start) must leave EXACTLY one loop connected, and a dying loop must
 * never abort or release the live loop's connection.
 */
import { MutationObserver, QueryClient, QueryObserver } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const transport = vi.hoisted(() => ({
  getAuthHeaders: vi.fn(),
  streamFetch: vi.fn(),
}));

vi.mock('@/pages/ChatAgent/utils/api/transport', () => transport);

import {
  startThreadLifecycleFeed,
  stopThreadLifecycleFeed,
  subscribeThreadCompactions,
  type ThreadCompacted,
} from '../feedClient';
import {
  applyFeedEvent,
  getEffectiveObservation,
  getThreadAttention,
  resetThreadLifecycle,
} from '../store';
import { isThreadRemoved } from '@/lib/deletedThreads';
import * as workflowStatus from '@/pages/ChatAgent/utils/api/workflowStatus';
import { putComputerWait, rereadComputerWaits, type KnownWait } from '../computerWait';
import { CACHE_ONLY_META, queryKeys } from '@/lib/queryKeys';
import { threadFieldMutationKey } from '@/lib/threadFieldMutations';
import {
  getNavThreadsSnapshot,
  resetSharedWorkspaceThreads,
  setSharedWorkspaceThreads,
} from '@/lib/navThreadsStore';

/** One captured feed connection; stays open until settled or aborted. */
interface Conn {
  signal: AbortSignal;
  emit: (event: Record<string, unknown>) => void;
  /** Close it the way the server does at the duration cap. */
  close: () => void;
}

const closed = new WeakSet<Conn>();

let conns: Conn[] = [];
let pendingAuth: Array<() => void> = [];
let queryClient: QueryClient;

/** Connections that were neither closed by the server nor aborted. */
function liveConns(): Conn[] {
  return conns.filter((c) => !c.signal.aborted && !closed.has(c));
}

function installStreamFetch(): void {
  transport.streamFetch.mockImplementation(
    (
      _url: string,
      opts: RequestInit,
      onEvent: (event: Record<string, unknown>) => void,
    ) =>
      new Promise((resolve) => {
        const signal = opts.signal as AbortSignal;
        const done = (): void =>
          resolve({ disconnected: false, aborted: signal.aborted, contentLocation: null });
        const conn: Conn = {
          signal,
          emit: onEvent,
          close: () => {
            closed.add(conn);
            done();
          },
        };
        conns.push(conn);
        signal.addEventListener('abort', done);
      }),
  );
}

/** Let every queued microtask + due timer run. */
async function flush(ms = 0): Promise<void> {
  await vi.advanceTimersByTimeAsync(ms);
}

beforeEach(() => {
  vi.useFakeTimers();
  conns = [];
  pendingAuth = [];
  queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  resetThreadLifecycle();
  resetSharedWorkspaceThreads();
  transport.getAuthHeaders.mockReset();
  transport.getAuthHeaders.mockResolvedValue({});
  transport.streamFetch.mockReset();
  installStreamFetch();
});

afterEach(async () => {
  stopThreadLifecycleFeed();
  pendingAuth.forEach((r) => r());
  await flush();
  vi.useRealTimers();
  queryClient.clear();
});

describe('threadLifecycleFeed — generation guard', () => {
  it('stop during backoff then start leaves exactly one live loop', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    expect(conns).toHaveLength(1);

    // Short-lived connection → the loop drops into its backoff sleep.
    conns[0].close();
    await flush();
    expect(liveConns()).toHaveLength(0);
    expect(vi.getTimerCount()).toBe(1); // the backoff nap

    // stop() must cut the nap short, not merely mark it stale.
    stopThreadLifecycleFeed();
    expect(vi.getTimerCount()).toBe(0);

    startThreadLifecycleFeed(queryClient);
    await flush();

    // The stale loop's sleep was interrupted and it bailed; only the restart
    // connected. Long idle proves it isn't reconnecting behind the live one.
    await flush(120_000);
    expect(conns).toHaveLength(2);
    expect(liveConns()).toHaveLength(1);
    expect(liveConns()[0]).toBe(conns[1]);
  });

  it('stop while suspended lets the next start connect', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    expect(conns).toHaveLength(1);

    window.dispatchEvent(new Event('pagehide'));
    await flush();
    expect(conns[0].signal.aborted).toBe(true);
    expect(liveConns()).toHaveLength(0);

    stopThreadLifecycleFeed();
    startThreadLifecycleFeed(queryClient);
    await flush();

    expect(conns).toHaveLength(2);
    expect(liveConns()).toHaveLength(1);
    await flush(120_000);
    expect(conns).toHaveLength(2);
  });

  it('stop during pending auth never opens the connection', async () => {
    transport.getAuthHeaders.mockImplementation(
      () =>
        new Promise<Record<string, string>>((resolve) => {
          pendingAuth.push(() => resolve({}));
        }),
    );

    startThreadLifecycleFeed(queryClient);
    await flush();
    expect(transport.getAuthHeaders).toHaveBeenCalledTimes(1);
    expect(conns).toHaveLength(0);

    stopThreadLifecycleFeed();
    pendingAuth.shift()!();
    await flush(120_000);
    expect(conns).toHaveLength(0);

    // A later start still works.
    transport.getAuthHeaders.mockResolvedValue({});
    startThreadLifecycleFeed(queryClient);
    await flush();
    expect(liveConns()).toHaveLength(1);
  });

  it('a stale loop cannot release the live loop\'s abort controller', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    const stale = conns[0];

    // Restart with the stale loop still inside its (now aborted) streamFetch:
    // start() publishes the new controller before the stale loop's `finally`
    // gets to run.
    stopThreadLifecycleFeed();
    startThreadLifecycleFeed(queryClient);
    await flush();

    expect(stale.signal.aborted).toBe(true);
    expect(conns).toHaveLength(2);
    const live = conns[1];
    expect(live.signal.aborted).toBe(false);

    // If the stale loop's finally had nulled client.abort, this stop would be
    // unable to reach the live connection.
    stopThreadLifecycleFeed();
    expect(live.signal.aborted).toBe(true);
  });
});

describe('threadLifecycleFeed — thread_archived', () => {
  it('prunes the archived thread the same way a delete does', async () => {
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    applyFeedEvent({
      type: 'run_settled',
      thread_id: 't-arch',
      run_id: 'r1',
      run_seq: 5,
      status: 'completed',
    });
    expect(getEffectiveObservation('t-arch')?.status).toBe('completed');

    invalidate.mockClear();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_archived',
      thread_id: 't-arch',
      workspace_id: 'w1',
    });
    await flush(400);

    // Entry gone: the archived row leaves the snapshot and takes its unseen
    // state with it (the store suite pins that prune clears every derivation).
    expect(getEffectiveObservation('t-arch')).toBeUndefined();
    expect(invalidate).toHaveBeenCalledWith({
      queryKey: queryKeys.threads.byWorkspace('w1'),
    });
  });

  it.each([
    ['another run of the thread', { type: 'run_started', run_id: 'r2', run_seq: 6 }, true],
    ['its end without one', { type: 'turn_wait_ended', run_id: 'r1' }, true],
    ['the end of an earlier wait', { type: 'turn_wait_ended', run_id: 'r0' }, false],
    ['the late word of its own start', { type: 'run_started', run_id: 'r1', run_seq: 5 }, false],
  ])('ends a thread\'s wait for its computer on %s', async (_name, event, ends) => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    const wait = {
      runId: 'r1', userId: 'u1', computerId: 'c1', computerName: null, began: false, answersWithout: true, outage: false,
    };
    putComputerWait(queryClient, 't-w', wait);
    conns[0].emit({ event: 'thread_lifecycle', thread_id: 't-w', workspace_id: 'w1', ...event });
    await flush();
    expect(queryClient.getQueryData(queryKeys.threads.computerWait('t-w'))).toEqual(ends ? { ...wait, ended: true } : wait);
  });

  it('loads a thread again whose wait ended though this page knew of none', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    const entry = (tid: string) => queryClient.getQueryData<KnownWait>(queryKeys.threads.computerWait(tid));
    const over = (tid: string, runId = 'r1') => conns[0].emit({ event: 'thread_lifecycle', type: 'turn_wait_ended', thread_id: tid, workspace_id: 'w1', run_id: runId });
    // Opened as the day ran out: no wait any more, and not yet never sent.
    over('t-late');
    // This page stopped the wait itself, and has shown that already.
    putComputerWait(queryClient, 't-own', { runId: 'r1', userId: 'u1', computerId: null, computerName: null, began: false, answersWithout: true, outage: false });
    putComputerWait(queryClient, 't-own', null);
    over('t-own');
    await flush();
    expect(entry('t-late')).toMatchObject({ runId: 'r1', ended: true });
    expect(entry('t-own')).toMatchObject({ runId: 'r1', shown: true });
    // A later wait of the same thread, on another device.
    over('t-own', 'r2');
    await flush();
    expect(entry('t-own')).toMatchObject({ runId: 'r2', ended: true });
    expect(entry('t-own')?.shown).toBeUndefined();
  });

  it('lets nothing said before a wait changed undo the change', async () => {
    const wait = (runId: string) => ({
      runId, userId: 'u1', computerId: 'c1', computerName: null, began: false, answersWithout: true, outage: false,
    });
    const entry = () => queryClient.getQueryData<KnownWait>(queryKeys.threads.computerWait('t-w'));
    let answer: (status: unknown) => void = () => {};
    vi.spyOn(workflowStatus, 'getWorkflowStatus').mockImplementation(() => new Promise((r) => { answer = r as never; }));
    const askedThen = async (meanwhile: () => void, told: unknown) => {
      const read = rereadComputerWaits(queryClient, 't-w');
      meanwhile();
      answer({ waiting_for_computer: told });
      await read;
    };
    putComputerWait(queryClient, 't-w', wait('r1'));
    // Stopped while the status that still names it was on its way.
    await askedThen(() => putComputerWait(queryClient, 't-w', null), { run_id: 'r1' });
    expect(entry()).toMatchObject({ runId: 'r1', shown: true });
    // So does the frame that parked it, when it comes late.
    putComputerWait(queryClient, 't-w', wait('r1'));
    expect(entry()).toMatchObject({ runId: 'r1', ended: true });
    // The next turn waits, and the read that knew of none came before it did.
    putComputerWait(queryClient, 't-w', wait('r2'));
    await askedThen(() => putComputerWait(queryClient, 't-w', wait('r3')), null);
    expect(entry()).toEqual(wait('r3'));
  });

  it('asks about the waits it shows after it was cut off, when one may have ended', async () => {
    const status = vi.spyOn(workflowStatus, 'getWorkflowStatus').mockImplementation(async (tid) => (
      { waiting_for_computer: tid === 't-on' ? { run_id: 'r1' } : null } as never));
    const wait = {
      runId: 'r1', userId: 'u1', computerId: 'c1', computerName: null, began: false, answersWithout: true, outage: false,
    };
    putComputerWait(queryClient, 't-on', wait);
    putComputerWait(queryClient, 't-over', wait);
    await rereadComputerWaits(queryClient);
    const ended = (tid: string) => !!queryClient.getQueryData<KnownWait>(queryKeys.threads.computerWait(tid))?.ended;
    expect([ended('t-on'), ended('t-over')]).toEqual([false, true]);
    // One known to be over is not asked about again.
    status.mockClear();
    await rereadComputerWaits(queryClient);
    expect(status.mock.calls.map(([tid]) => tid)).toEqual(['t-on']);
  });

  it.each(['thread_archived', 'thread_deleted', 'thread_unarchived'])(
    'reads comments and destinations again on %s, which no artifact event says',
    async (type) => {
      const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
      startThreadLifecycleFeed(queryClient);
      await flush();
      invalidate.mockClear();
      conns[0].emit({ event: 'thread_lifecycle', type, thread_id: 't-x', workspace_id: 'w1' });
      await flush(400);
      expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.artifacts.allDestinations });
      expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.artifacts.allQueued });
    },
  );

  it('drops the row from cached lists and the Show-more store, sparing the archived view', async () => {
    // Cross-tab archive: the invalidate only reaches enabled observers, so the
    // event must remove the row from the caches + the nav store directly —
    // otherwise the sidebar (cache-only page-0 observers, store extras) keeps
    // rendering it until reload.
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    const archivedKey = queryKeys.threads.gallery('w1', true);
    const rows = () => [{ thread_id: 't-arch' }, { thread_id: 't-keep' }];
    queryClient.setQueryData(finiteKey, { threads: rows(), total: 2 });
    queryClient.setQueryData(archivedKey, {
      pages: [{ threads: [{ thread_id: 't-arch' }], total: 1 }],
      pageParams: [0],
    });
    setSharedWorkspaceThreads(() => ({ w1: { threads: rows(), loading: false, total: 2 } }));

    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_archived',
      thread_id: 't-arch',
      workspace_id: 'w1',
    });
    await flush(400);

    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ thread_id: string }> };
    expect(finite.threads.map((t) => t.thread_id)).toEqual(['t-keep']);
    expect(getNavThreadsSnapshot()['w1'].threads.map((t) => t.thread_id)).toEqual(['t-keep']);
    // The archived view legitimately holds the row — it must be spared.
    const archived = queryClient.getQueryData(archivedKey) as { pages: Array<{ threads: Array<{ thread_id: string }> }> };
    expect(archived.pages[0].threads.map((t) => t.thread_id)).toEqual(['t-arch']);
  });

  it('thread_unarchived drops the row from the archived view only and refetches the lists', async () => {
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    const archivedKey = queryKeys.threads.gallery('w1', true);
    queryClient.setQueryData(finiteKey, { threads: [{ thread_id: 't-keep' }], total: 1 });
    queryClient.setQueryData(archivedKey, {
      pages: [{ threads: [{ thread_id: 't-back' }, { thread_id: 't-stay' }], total: 2 }],
      pageParams: [0],
    });

    invalidate.mockClear();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_unarchived',
      thread_id: 't-back',
      workspace_id: 'w1',
    });
    await flush(400);

    const archived = queryClient.getQueryData(archivedKey) as { pages: Array<{ threads: Array<{ thread_id: string }> }> };
    expect(archived.pages[0].threads.map((t) => t.thread_id)).toEqual(['t-stay']);
    // Live lists are untouched here — the invalidate refetch re-adds the row.
    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ thread_id: string }> };
    expect(finite.threads.map((t) => t.thread_id)).toEqual(['t-keep']);
    expect(invalidate).toHaveBeenCalledWith({
      queryKey: queryKeys.threads.byWorkspace('w1'),
    });
  });

  it('marks a thread archived in another tab removed, until one brings it back', async () => {
    // The nav tree's reveal reads the mark: a thread open here and archived
    // elsewhere is in no page, and one brought back is in one again.
    startThreadLifecycleFeed(queryClient);
    await flush();
    const emit = (type: string) => conns[0].emit({ event: 'thread_lifecycle', type, thread_id: 't-x', workspace_id: 'w1' });

    emit('thread_archived');
    await flush(400);
    expect(isThreadRemoved('t-x')).toBe(true);

    emit('thread_unarchived');
    await flush(400);
    expect(isThreadRemoved('t-x')).toBe(false);
  });
});

describe('threadLifecycleFeed — thread_title', () => {
  it('propagates a title clear (empty string) instead of dropping it', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    queryClient.setQueryData(finiteKey, {
      threads: [{ thread_id: 't1', title: 'Old', updated_at: '2026-01-01T00:00:00Z' }],
      total: 1,
    });

    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_title',
      thread_id: 't1',
      workspace_id: 'w1',
      title: '',
      updated_at: '2026-01-02T00:00:00Z',
    });
    await flush(400);

    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ title?: string }> };
    expect(finite.threads[0].title).toBe('');
  });
});

describe('threadLifecycleFeed — thread_pinned', () => {
  it('patches the flag in cached lists and refetches for ordering', async () => {
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    queryClient.setQueryData(finiteKey, {
      threads: [{ thread_id: 't1', is_pinned: false }, { thread_id: 't2', is_pinned: false }],
      total: 2,
    });

    invalidate.mockClear();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_pinned',
      thread_id: 't1',
      workspace_id: 'w1',
      pinned: true,
    });
    await flush(400);

    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ thread_id: string; is_pinned?: boolean }> };
    expect(finite.threads.find((t) => t.thread_id === 't1')?.is_pinned).toBe(true);
    expect(finite.threads.find((t) => t.thread_id === 't2')?.is_pinned).toBe(false);
    expect(invalidate).toHaveBeenCalledWith({
      queryKey: queryKeys.threads.byWorkspace('w1'),
    });
  });
});

describe('threadLifecycleFeed — thread_subagents', () => {
  it('rereads an open thread whose switch moved, and skips one that already agrees', async () => {
    // t3 followed the default, so a value of its own is a move whatever the default.
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    queryClient.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1', subagents_allowed: true });
    queryClient.setQueryData(queryKeys.threads.detail('t2'), { thread_id: 't2', subagents_allowed: false });
    queryClient.setQueryData(queryKeys.threads.detail('t3'), { thread_id: 't3', subagents_allowed: null });

    invalidate.mockClear();
    for (const thread_id of ['t1', 't2', 't3']) {
      conns[0].emit({
        event: 'thread_lifecycle',
        type: 'thread_subagents',
        thread_id,
        workspace_id: 'w1',
        subagents_allowed: false,
      });
    }
    await flush(400);

    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t1') });
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t2') });
    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t3') });
  });

  it("only marks the row stale while this tab's own flip on it is saving, whose settle reads it", async () => {
    const getThread = vi.fn().mockResolvedValue({ thread_id: 't1', subagents_allowed: true });
    const key = queryKeys.threads.detail('t1');
    const observer = new QueryObserver(queryClient, { queryKey: key, queryFn: getThread, staleTime: Infinity });
    const unsubscribe = observer.subscribe(() => {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    getThread.mockClear();

    const flip = new MutationObserver(queryClient, {
      mutationKey: threadFieldMutationKey('t1', 'subagents_allowed'),
      mutationFn: () => new Promise(() => {}),
    });
    void flip.mutate();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_subagents',
      thread_id: 't1',
      workspace_id: 'w1',
      subagents_allowed: false,
    });
    await flush(400);

    expect(getThread).not.toHaveBeenCalled();
    expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true);
    unsubscribe();
  });

  it("only marks the row stale while this tab's model pick on it is saving too", async () => {
    // A read now would land over the pick and flicker the model back.
    const getThread = vi.fn().mockResolvedValue({ thread_id: 't1', llm_model: 'model-a', subagents_allowed: true });
    const key = queryKeys.threads.detail('t1');
    const observer = new QueryObserver(queryClient, { queryKey: key, queryFn: getThread, staleTime: Infinity });
    const unsubscribe = observer.subscribe(() => {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    getThread.mockClear();

    const pick = new MutationObserver(queryClient, {
      mutationKey: threadFieldMutationKey('t1', 'llm_model'),
      mutationFn: () => new Promise(() => {}),
    });
    void pick.mutate();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_subagents',
      thread_id: 't1',
      workspace_id: 'w1',
      subagents_allowed: false,
    });
    await flush(400);

    expect(getThread).not.toHaveBeenCalled();
    expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true);
    unsubscribe();
  });

  it('asks again when a flip back arrives while the read of the first is still out', async () => {
    // The second event matches the cached row, which the read in flight is
    // about to replace with the first event's value.
    const getThread = vi.fn().mockResolvedValue({ thread_id: 't1', subagents_allowed: false });
    const key = queryKeys.threads.detail('t1');
    const observer = new QueryObserver(queryClient, { queryKey: key, queryFn: getThread, staleTime: Infinity });
    const unsubscribe = observer.subscribe(() => {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    getThread.mockClear();

    let answerOn!: (row: unknown) => void;
    let answerOff!: (row: unknown) => void;
    getThread
      .mockReturnValueOnce(new Promise((resolve) => { answerOn = resolve; }))
      .mockReturnValueOnce(new Promise((resolve) => { answerOff = resolve; }));
    const emit = (subagents_allowed: boolean) => conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_subagents',
      thread_id: 't1',
      workspace_id: 'w1',
      subagents_allowed,
    });

    emit(true);
    await flush();
    expect(getThread).toHaveBeenCalledTimes(1);
    emit(false);
    await flush();
    answerOn({ thread_id: 't1', subagents_allowed: true });
    await flush();
    answerOff?.({ thread_id: 't1', subagents_allowed: false });
    await flush(400);

    expect(getThread).toHaveBeenCalledTimes(2);
    expect(queryClient.getQueryData<{ subagents_allowed: boolean }>(key)?.subagents_allowed).toBe(false);
    unsubscribe();
  });

  it('reads an open thread whose first read failed, which no switch shows until one lands', async () => {
    const getThread = vi.fn().mockRejectedValueOnce(new Error('offline'));
    const key = queryKeys.threads.detail('t1');
    const observer = new QueryObserver(queryClient, { queryKey: key, queryFn: getThread, retry: false });
    const unsubscribe = observer.subscribe(() => {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    expect(queryClient.getQueryState(key)?.status).toBe('error');

    getThread.mockResolvedValue({ thread_id: 't1', subagents_allowed: false });
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_subagents',
      thread_id: 't1',
      workspace_id: 'w1',
      subagents_allowed: false,
    });
    await flush(400);

    expect(queryClient.getQueryData<{ subagents_allowed: boolean }>(key)?.subagents_allowed).toBe(false);
    unsubscribe();
  });

  it('rereads a thread that went back to following the default', async () => {
    // A row from a server that predates the field counts as following it too.
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    queryClient.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1', subagents_allowed: true });
    queryClient.setQueryData(queryKeys.threads.detail('t2'), { thread_id: 't2', subagents_allowed: null });
    queryClient.setQueryData(queryKeys.threads.detail('t3'), { thread_id: 't3' });

    invalidate.mockClear();
    for (const thread_id of ['t1', 't2', 't3']) {
      conns[0].emit({
        event: 'thread_lifecycle',
        type: 'thread_subagents',
        thread_id,
        workspace_id: 'w1',
        subagents_allowed: null,
      });
    }
    await flush(400);

    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t1') });
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t2') });
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t3') });
  });
});

describe('threadLifecycleFeed — thread_compacted', () => {
  it('tells the views of a summary written while the thread sat idle', async () => {
    const heard: ThreadCompacted[] = [];
    const unsubscribe = subscribeThreadCompactions((c) => heard.push(c));
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_compacted',
      thread_id: 't1',
      workspace_id: 'w1',
      original_message_count: 214,
      summary_text: 'what happened',
    });
    await flush();
    unsubscribe();
    expect(heard).toEqual([{ threadId: 't1', originalMessageCount: 214, summaryText: 'what happened' }]);
  });
});

describe('threadLifecycleFeed — thread_tuning', () => {
  it('rereads an open thread whose effort or speed moved, and skips one that already agrees', async () => {
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    queryClient.setQueryData(queryKeys.threads.detail('t1'), { thread_id: 't1', reasoning_effort: 'low', speed: null });
    queryClient.setQueryData(queryKeys.threads.detail('t2'), { thread_id: 't2', reasoning_effort: 'high', speed: null });
    // From a server that predates the fields: absent follows Settings, as null does.
    queryClient.setQueryData(queryKeys.threads.detail('t3'), { thread_id: 't3' });

    invalidate.mockClear();
    for (const thread_id of ['t1', 't2', 't3']) {
      conns[0].emit({
        event: 'thread_lifecycle',
        type: 'thread_tuning',
        thread_id,
        workspace_id: 'w1',
        reasoning_effort: thread_id === 't3' ? null : 'high',
        speed: null,
      });
    }
    await flush(400);

    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t1') });
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t2') });
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.threads.detail('t3') });
  });

  it('rereads an analyst thread when a hand-off changed only its model', async () => {
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();
    const key = queryKeys.threads.detail('t1');
    const tuning = { reasoning_effort: 'low', speed: null };
    queryClient.setQueryData(key, { thread_id: 't1', llm_model: 'old', ...tuning });
    invalidate.mockClear();
    conns[0].emit({
      event: 'thread_lifecycle', type: 'thread_tuning', thread_id: 't1',
      llm_model: 'new', ...tuning,
    });
    await flush(400);
    expect(invalidate).toHaveBeenCalledWith({ queryKey: key });
  });

  it("only marks the row stale while this tab's own pick on it is saving", async () => {
    const getThread = vi.fn().mockResolvedValue({ thread_id: 't1', reasoning_effort: 'low' });
    const key = queryKeys.threads.detail('t1');
    const observer = new QueryObserver(queryClient, { queryKey: key, queryFn: getThread, staleTime: Infinity });
    const unsubscribe = observer.subscribe(() => {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    getThread.mockClear();

    const pick = new MutationObserver(queryClient, {
      mutationKey: threadFieldMutationKey('t1', 'reasoning_effort'),
      mutationFn: () => new Promise(() => {}),
    });
    void pick.mutate();
    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'thread_tuning',
      thread_id: 't1',
      workspace_id: 'w1',
      reasoning_effort: 'high',
      speed: 'fast',
    });
    await flush(400);

    expect(getThread).not.toHaveBeenCalled();
    expect(queryClient.getQueryState(key)?.isInvalidated).toBe(true);
    unsubscribe();
  });
});

describe('threadLifecycleFeed — cache-only list refetch', () => {
  it('explicitly fetches an invalidated list whose only observers opt in', async () => {
    // The nav tree's page-0 queries observe with `enabled: false`, which
    // invalidateQueries (refetchType 'active') marks stale but never refetches
    // — a thread started in the background would stay missing until the user
    // navigates into the workspace.
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    queryClient.setQueryData(finiteKey, { threads: [], total: 0 });
    const queryFn = vi.fn().mockResolvedValue({ threads: [{ thread_id: 't-new' }], total: 1 });
    const observer = new QueryObserver(queryClient, {
      queryKey: finiteKey,
      queryFn,
      enabled: false,
      meta: CACHE_ONLY_META,
    });
    const unsubscribe = observer.subscribe(() => {});

    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'run_started',
      thread_id: 't-new',
      workspace_id: 'w1',
      run_id: 'r1',
      run_seq: 1,
      status: 'running',
    });
    await flush(400);

    expect(queryFn).toHaveBeenCalledTimes(1);
    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ thread_id: string }> };
    expect(finite.threads.map((t) => t.thread_id)).toEqual(['t-new']);
    unsubscribe();
  });

  it('leaves observer-less queries lazy', async () => {
    // An unmounted gallery's cache entry has zero observers — invalidation
    // alone is right there (it refetches on next mount); eager-fetching every
    // stale entry would refetch views nobody is rendering. The queryFn arrives
    // via defaults rather than an observer so the entry stays observer-less
    // while still being fetchable — otherwise nothing here can fail.
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    const queryFn = vi.fn().mockResolvedValue({ threads: [{ thread_id: 't-new' }], total: 1 });
    queryClient.setQueryDefaults(finiteKey, { queryFn });
    queryClient.setQueryData(finiteKey, { threads: [], total: 0 });

    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'run_started',
      thread_id: 't-new',
      workspace_id: 'w1',
      run_id: 'r1',
      run_seq: 1,
      status: 'running',
    });
    await flush(400);

    expect(queryFn).not.toHaveBeenCalled();
    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ thread_id: string }> };
    expect(finite.threads).toEqual([]);
  });

  it('still fetches when only one of several observers opts in', async () => {
    // Observers on one key share its arguments, so one voucher covers the key.
    // This is the production shape, not an edge case: a page-0 list is observed
    // by the sidebar tree (opted in) AND by every parked ChatView, which mounts
    // useNavigationData disabled and registers a plain no-meta observer on its
    // own workspace's list. Requiring every observer to opt in froze exactly
    // the lists this refetch exists to thaw.
    startThreadLifecycleFeed(queryClient);
    await flush();

    const finiteKey = [...queryKeys.threads.byWorkspace('w1'), 10, 0];
    queryClient.setQueryData(finiteKey, { threads: [], total: 0 });
    const queryFn = vi.fn().mockResolvedValue({ threads: [{ thread_id: 't-new' }], total: 1 });
    const navObserver = new QueryObserver(queryClient, {
      queryKey: finiteKey,
      queryFn,
      enabled: false,
      meta: CACHE_ONLY_META,
    });
    const parkedChatView = new QueryObserver(queryClient, {
      queryKey: finiteKey,
      queryFn,
      enabled: false,
    });
    const unsubscribes = [navObserver.subscribe(() => {}), parkedChatView.subscribe(() => {})];

    conns[0].emit({
      event: 'thread_lifecycle',
      type: 'run_started',
      thread_id: 't-new',
      workspace_id: 'w1',
      run_id: 'r1',
      run_seq: 1,
      status: 'running',
    });
    await flush(400);

    expect(queryFn).toHaveBeenCalledTimes(1);
    const finite = queryClient.getQueryData(finiteKey) as { threads: Array<{ thread_id: string }> };
    expect(finite.threads.map((t) => t.thread_id)).toEqual(['t-new']);
    unsubscribes.forEach((u) => u());
  });

  it('leaves a disabled query that never opted in alone on a full resync', async () => {
    // `enabled: false` also means "the argument isn't here yet" — ChatAgent's
    // thread lookup with no :threadId, the nav tree's page-0 query with no
    // current workspace. Those queryFns throw on the missing id, so fetching
    // them parks a permanent error that ChatAgent's redirect effect then reads
    // on every navigation, bouncing the user out of /chat/* forever. The
    // connection's first snapshot invalidates the whole threads prefix, which
    // is what used to sweep these argument-less entries in.
    startThreadLifecycleFeed(queryClient);
    await flush();

    const detailKey = queryKeys.threads.detail(undefined as unknown as string);
    queryClient.setQueryData(detailKey, { thread_id: null });
    const queryFn = vi.fn().mockRejectedValue(new Error('Thread ID is required'));
    const observer = new QueryObserver(queryClient, { queryKey: detailKey, queryFn, enabled: false });
    const unsubscribe = observer.subscribe(() => {});

    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);

    expect(queryFn).not.toHaveBeenCalled();
    expect(queryClient.getQueryState(detailKey)?.status).not.toBe('error');
    unsubscribe();
  });
});

describe('threadLifecycleFeed — snapshot invalidation', () => {
  it('a reconnect reads open artifacts again, their events having no replay', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    const commentsKey = queryKeys.artifacts.comments('a1');
    const queuedKey = queryKeys.artifacts.queued('t1');
    const statusKey = queryKeys.artifacts.status('a1');
    const sharedKey = queryKeys.shareLinks.shared('w1');
    for (const key of [commentsKey, queuedKey, statusKey, sharedKey]) queryClient.setQueryData(key, []);

    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);

    expect(queryClient.getQueryState(commentsKey)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queuedKey)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(sharedKey)?.isInvalidated).toBe(true);
    // It reads the computer, so only a view that needs it asks.
    expect(queryClient.getQueryState(statusKey)?.isInvalidated).toBe(false);
  });

  it.each([
    ['names no thread, as Mark all read does', undefined, true],
    ['names a thread, whose deck alone reads again', 't1', false],
  ])('a comment change that %s', async (_rule, threadId, every) => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    const named = queryKeys.artifacts.queued('t1');
    const other = queryKeys.artifacts.queued('t2');
    for (const key of [named, other]) queryClient.setQueryData(key, []);

    conns[0].emit({
      event: 'thread_lifecycle', type: 'artifact_comment', artifact_id: 'a1', workspace_id: 'w1', path: 'r.html',
      thread_id: threadId, comment_ids: ['c1'],
    });
    await flush();

    expect(queryClient.getQueryState(named)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(other)?.isInvalidated).toBe(every);
  });

  it('a snapshot scopes its invalidate to the workspaces it touches', async () => {
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();
    // Consume the connection's first-snapshot resync so the scoped path runs.
    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);

    invalidate.mockClear();
    conns[0].emit({
      event: 'snapshot',
      as_of_seq: 2,
      oldest_included_unseen_seq: 0,
      live: [
        { thread_id: 't1', workspace_id: 'w1', run_id: 'r1', run_seq: 2, status: 'running', last_seen_run_seq: 0 },
      ],
      unseen: [
        { thread_id: 't2', workspace_id: 'w2', run_id: 'r2', run_seq: 1, status: 'completed', last_seen_run_seq: 0 },
      ],
    });
    await flush(400);

    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.byWorkspace('w1') });
    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.byWorkspace('w2') });
    expect(invalidate).not.toHaveBeenCalledWith({ queryKey: queryKeys.threads.all });
  });

  it("a connection's first snapshot invalidates the whole threads prefix", async () => {
    // Events may have been missed while detached (frozen tab, backend restart,
    // 600s cap) and the feed has no replay — the first frame of every
    // connection must re-read server truth for all enabled observers.
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    startThreadLifecycleFeed(queryClient);
    await flush();

    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.all });

    // Healthy close (server duration cap) → instant re-attach → resync again.
    await flush(31_000);
    conns[0].close();
    await flush();
    expect(liveConns()).toHaveLength(1);

    invalidate.mockClear();
    liveConns()[0].emit({ event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    expect(invalidate).toHaveBeenCalledWith({ queryKey: queryKeys.threads.all });
  });
});

describe('threadLifecycleFeed — shared workspaces', () => {
  const sharedList = (...ids: string[]) => ({
    can_create: false,
    workspaces: ids.map((id) => ({
      workspace: { workspace_id: id },
      shared: { role: 'member', can_manage: false, everyone: false, created_by: null },
    })),
  });

  it('a members change reads the people again and touches no thread', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(queryKeys.sharedWorkspaces.members('w1'), []);
    queryClient.setQueryData(queryKeys.threads.byWorkspace('w1'), { threads: [] });

    conns[0].emit({ event: 'thread_lifecycle', type: 'shared_members', workspace_id: 'w1' });
    await flush(400);

    expect(queryClient.getQueryState(queryKeys.sharedWorkspaces.members('w1'))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.threads.byWorkspace('w1'))?.isInvalidated).toBe(false);
  });

  it("another member's turn ending reads the shared workspace's files again", async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(queryKeys.sharedWorkspaces.list(), sharedList('w1'));
    queryClient.setQueryData(queryKeys.workspaceFiles.workspace('w1'), []);
    queryClient.setQueryData(queryKeys.workspaceFiles.workspace('mine'), []);

    for (const [ws, t] of [['w1', 't1'], ['mine', 't2']]) {
      conns[0].emit({
        event: 'thread_lifecycle', type: 'run_settled', thread_id: t, workspace_id: ws,
        run_id: `r-${t}`, run_seq: 3, status: 'completed',
      });
    }
    await flush(400);

    expect(queryClient.getQueryState(queryKeys.workspaceFiles.workspace('w1'))?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.workspaceFiles.workspace('mine'))?.isInvalidated).toBe(false);
  });

  it("a connection's first snapshot reads the shared list again, its events having no replay", async () => {
    queryClient.setQueryData(queryKeys.sharedWorkspaces.list(), sharedList('w1'));
    startThreadLifecycleFeed(queryClient);
    await flush();

    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);

    expect(queryClient.getQueryState(queryKeys.sharedWorkspaces.list())?.isInvalidated).toBe(true);
  });
});

describe('threadLifecycleFeed: agent requests waiting on the user', () => {
  const pendingKey = queryKeys.cliApprovals.pending();
  const cached = (ids: string[]) => ids.map((approval_id) => ({ approval_id }));
  const frame = (seq: number, extra: Record<string, unknown> = {}) => ({
    event: 'snapshot', as_of_seq: seq, oldest_included_unseen_seq: 0, live: [], unseen: [], ...extra,
  });

  it('a cli_approval event reads the waiting list again', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(pendingKey, cached(['ap-1']));

    conns[0].emit({ event: 'thread_lifecycle', type: 'cli_approval', approval_id: 'ap-1', status: 'approved' });
    await flush();

    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);
  });

  it('a snapshot reads the list again only when its ids differ from the cached ones', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit(frame(1, { pending_approvals: [] }));
    await flush(400);

    queryClient.setQueryData(pendingKey, cached(['ap-1', 'ap-2']));
    conns[0].emit(frame(2, { pending_approvals: ['ap-2', 'ap-1'] }));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(false);

    conns[0].emit(frame(3, { pending_approvals: ['ap-2'] }));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);
  });

  it("a snapshot without the field leaves the list alone, except a connection's first", async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(pendingKey, cached(['ap-1']));

    conns[0].emit(frame(1));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);

    queryClient.setQueryData(pendingKey, cached(['ap-1']));
    conns[0].emit(frame(2));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(false);
  });

  // A computer's `la vault delete` changes the vault with no request of the
  // app's own, so only the event refreshes an open Secrets list.
  it('a vault_changed event reads the secrets and MCP status again', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(queryKeys.userVault.secrets(), { secrets: [] });
    queryClient.setQueryData(queryKeys.mcp.all, []);

    conns[0].emit({ event: 'thread_lifecycle', type: 'vault_changed' });
    await flush();

    expect(queryClient.getQueryState(queryKeys.userVault.secrets())?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.mcp.all)?.isInvalidated).toBe(true);
  });

  // The feed has no replay, so a vault_changed sent while detached is lost.
  it("a connection's first snapshot reads the secrets again, and a later one leaves them", async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(queryKeys.userVault.secrets(), { secrets: [] });
    queryClient.setQueryData(queryKeys.mcp.all, []);

    conns[0].emit(frame(1));
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.userVault.secrets())?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(queryKeys.mcp.all)?.isInvalidated).toBe(true);

    queryClient.setQueryData(queryKeys.userVault.secrets(), { secrets: [] });
    queryClient.setQueryData(queryKeys.mcp.all, []);
    conns[0].emit(frame(2));
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.userVault.secrets())?.isInvalidated).toBe(false);
    expect(queryClient.getQueryState(queryKeys.mcp.all)?.isInvalidated).toBe(false);

    // The server closes at its duration cap; the next connection resyncs again.
    await flush(31_000);
    conns[0].close();
    await flush();
    liveConns()[0].emit(frame(3));
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.userVault.secrets())?.isInvalidated).toBe(true);
  });

  // The server can lose its Redis subscription while the stream stays open,
  // so a vault_changed sent in that gap shows only as a moved generation.
  it('a snapshot whose vault generation moved reads the secrets again, and one that did not leaves them', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    const frame = (seq: number, vault: string | null) => ({
      event: 'snapshot', as_of_seq: seq, oldest_included_unseen_seq: 0, live: [], unseen: [], vault_generation: vault,
    });
    const fresh = () => queryClient.setQueryData(queryKeys.userVault.secrets(), { secrets: [] });
    const stale = () => queryClient.getQueryState(queryKeys.userVault.secrets())?.isInvalidated;

    conns[0].emit(frame(1, '4'));
    await flush(400);

    fresh();
    conns[0].emit(frame(2, '4'));
    await flush(400);
    expect(stale()).toBe(false);

    conns[0].emit(frame(3, null));
    await flush(400);
    expect(stale()).toBe(false);

    conns[0].emit(frame(4, '5'));
    await flush(400);
    expect(stale()).toBe(true);
  });
});

describe('threadLifecycleFeed: vendor terms waiting on the user', () => {
  const pendingKey = queryKeys.vendorTerms.pending();
  const cached = (vendors: string[]) => vendors.map((vendor) => ({ vendor }));
  const frame = (seq: number, extra: Record<string, unknown> = {}) => ({
    event: 'snapshot', as_of_seq: seq, oldest_included_unseen_seq: 0, live: [], unseen: [], ...extra,
  });

  it('a vendor_terms event reads the pending list again', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(pendingKey, []);

    conns[0].emit({ event: 'thread_lifecycle', type: 'vendor_terms', vendors: ['firecrawl'] });
    await flush();

    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);
  });

  it('a snapshot reads the list again only when its vendors differ from the cached ones', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit(frame(1, { pending_vendor_terms: [] }));
    await flush(400);

    queryClient.setQueryData(pendingKey, cached(['firecrawl']));
    conns[0].emit(frame(2, { pending_vendor_terms: ['firecrawl'] }));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(false);

    conns[0].emit(frame(3, { pending_vendor_terms: [] }));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);
  });

  // A request answered and asked again while detached names the same vendor
  // with a new requested_at, which only reading the list again shows.
  it("a connection's first snapshot reads the list again even when its vendors match", async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(pendingKey, cached(['firecrawl']));

    conns[0].emit(frame(1, { pending_vendor_terms: ['firecrawl'] }));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);
  });

  it("a snapshot without the field leaves the list alone, except a connection's first", async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(pendingKey, cached(['firecrawl']));

    conns[0].emit(frame(1));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(true);

    queryClient.setQueryData(pendingKey, cached(['firecrawl']));
    conns[0].emit(frame(2));
    await flush(400);
    expect(queryClient.getQueryState(pendingKey)?.isInvalidated).toBe(false);
  });
});

describe('threadLifecycleFeed: computer status', () => {
  const listKey = queryKeys.computers.lists();
  const machine = (status: string) => ({
    computers: [{ computer_id: 'c-ml', kind: 'ssh', name: 'ml-server', status }],
    total: 1,
  });
  const statusOf = () =>
    queryClient.getQueryData<{ computers: { status: string }[] }>(listKey)?.computers[0].status;

  it('writes a computer_status event into the cached list and reads the list again', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(listKey, machine('running'));

    const stoppedAt = '2026-12-08T09:30:00Z';
    conns[0].emit({
      event: 'thread_lifecycle', type: 'computer_status', computer_id: 'c-ml', status: 'stopped', stopped_at: stoppedAt,
    });
    await flush();

    expect(statusOf()).toBe('stopped');
    // The server's time, so "Disconnected since" names this stop and not the one before.
    expect(queryClient.getQueryData<{ computers: { stopped_at?: string | null }[] }>(listKey)?.computers[0].stopped_at)
      .toBe(stoppedAt);
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(true);
  });

  it('ignores an event that names no computer or status', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(listKey, machine('running'));

    conns[0].emit({ event: 'thread_lifecycle', type: 'computer_status', status: 'stopped' });
    conns[0].emit({ event: 'thread_lifecycle', type: 'computer_status', computer_id: 'c-ml' });
    await flush();

    expect(statusOf()).toBe('running');
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(false);
  });

  it("reads the computers again on a connection's first snapshot, a missed event having no replay", async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(listKey, machine('running'));

    const filesKey = queryKeys.workspaceFiles.byWs('ws-1');
    queryClient.setQueryData(filesKey, { files: [] });

    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(true);
    // A panel left on a backup while the feed was down reads its files again.
    expect(queryClient.getQueryState(filesKey)?.isInvalidated).toBe(true);

    queryClient.setQueryData(listKey, machine('running'));
    conns[0].emit({ event: 'snapshot', as_of_seq: 2, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    expect(queryClient.getQueryState(listKey)?.isInvalidated).toBe(false);
  });
});

describe("threadLifecycleFeed — a bot's conversation", () => {
  const conversation = {
    thread_id: 't-bot', workspace_id: 'ws-home', title: 'Ada', bot_role: 'conversation', handle: 'ada-9976',
    run_status: 'completed', latest_run_seq: 3, latest_run_id: 'r3', last_seen_run_seq: 2,
  };
  const key = queryKeys.threads.botConversations();
  const bots = () => ({ threads: [conversation] });

  it('reads the bots list again when a snapshot no longer has a run it holds live', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    // Consume the connection's first-snapshot resync so the periodic path runs.
    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    queryClient.setQueryData(queryKeys.bots.list(), []);
    queryClient.setQueryData(key, { threads: [{ ...conversation, run_status: 'running' }] });

    // Still live in the snapshot: nothing to read.
    conns[0].emit({
      event: 'snapshot', as_of_seq: 2, oldest_included_unseen_seq: 0, unseen: [],
      live: [{ thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r3', run_seq: 3, status: 'running', last_seen_run_seq: 2 }],
    });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(false);

    // Waiting on the person there, the change unheard: the list reads again.
    conns[0].emit({
      event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, unseen: [],
      live: [{ thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r3', run_seq: 3, status: 'interrupted', last_seen_run_seq: 2 }],
    });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);

    // Gone from it, its settle unheard: the list reads again.
    queryClient.setQueryData(queryKeys.bots.list(), []);
    conns[0].emit({ event: 'snapshot', as_of_seq: 4, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);

    // So does one the list holds waiting on the person, once the snapshot has it no longer.
    queryClient.setQueryData(queryKeys.bots.list(), []);
    queryClient.setQueryData(key, { threads: [{ ...conversation, run_status: 'interrupted' }] });
    conns[0].emit({ event: 'snapshot', as_of_seq: 5, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);
  });

  it('reads the bots list again when a snapshot has a newer run than the list', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({ event: 'snapshot', as_of_seq: 1, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    queryClient.setQueryData(queryKeys.bots.list(), []);
    queryClient.setQueryData(key, bots());
    const unseen = (runSeq: number) => [
      { thread_id: 't-bot', workspace_id: 'ws-home', run_id: `r${runSeq}`, run_seq: runSeq, status: 'completed', last_seen_run_seq: 2 },
    ];

    // The run the list already has: nothing to read.
    conns[0].emit({ event: 'snapshot', as_of_seq: 2, oldest_included_unseen_seq: 0, live: [], unseen: unseen(3) });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(false);

    // A run that started and ended unheard: the list reads again.
    conns[0].emit({ event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, live: [], unseen: unseen(4) });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);
  });

  it("seeds its run state from the bots' conversations", async () => {
    queryClient.setQueryData(key, bots());
    startThreadLifecycleFeed(queryClient);
    await flush();
    expect(getThreadAttention().unseen.has('t-bot')).toBe(true);
  });

  it('seeds a bots list read after the feed started', async () => {
    startThreadLifecycleFeed(queryClient);
    await flush();
    queryClient.setQueryData(key, bots());
    expect(getThreadAttention().unseen.has('t-bot')).toBe(true);
  });

  it.each([false, true])('refreshes a new bot when a list read overlaps settlement (cached: %s)', async (cached) => {
    if (cached) queryClient.setQueryData(key, { threads: [{ thread_id: 'older-bot' }] });
    startThreadLifecycleFeed(queryClient);
    await flush();
    let finish!: () => void;
    const first = queryClient.fetchQuery({
      queryKey: queryKeys.bots.list(),
      queryFn: async () => {
        await new Promise<void>((resolve) => { finish = resolve; });
        queryClient.setQueryData(key, bots());
        return [];
      },
    });
    conns[0].emit({
      event: 'thread_lifecycle', type: 'run_settled', thread_id: 't-bot', workspace_id: 'ws-home',
      run_id: 'r4', run_seq: 4, status: 'completed',
    });
    await flush(400);
    finish();
    await first;
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);
  });

  it('rereads a bot\'s usage as a turn settles, which its own chat may not have run', async () => {
    const usage = queryKeys.threads.botUsage('b1');
    queryClient.setQueryData(usage, {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    const event = { event: 'thread_lifecycle', thread_id: 't-work', workspace_id: 'w1', run_id: 'r5', run_seq: 5 };
    conns[0].emit({ ...event, type: 'run_started', status: 'in_progress' });
    await flush(400);
    expect(queryClient.getQueryState(usage)?.isInvalidated).toBe(false);
    conns[0].emit({ ...event, type: 'run_settled', status: 'completed' });
    await flush(400);
    expect(queryClient.getQueryState(usage)?.isInvalidated).toBe(true);
  });

  it('rereads a bot\'s usage as a thread is deleted, but not as one is archived', async () => {
    const usage = queryKeys.threads.botUsage('b1');
    queryClient.setQueryData(usage, {});
    startThreadLifecycleFeed(queryClient);
    await flush();
    const event = { event: 'thread_lifecycle', thread_id: 't-work', workspace_id: 'w1' };
    conns[0].emit({ ...event, type: 'thread_archived' });
    await flush(400);
    expect(queryClient.getQueryState(usage)?.isInvalidated).toBe(false);
    conns[0].emit({ ...event, type: 'thread_deleted' });
    await flush(400);
    expect(queryClient.getQueryState(usage)?.isInvalidated).toBe(true);
  });

  it('refreshes the bot list that supplies the conversation metadata after a turn', async () => {
    queryClient.setQueryData(key, bots());
    queryClient.setQueryData(queryKeys.bots.list(), []);
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({
      event: 'thread_lifecycle', type: 'run_settled', thread_id: 't-bot', workspace_id: 'ws-home',
      run_id: 'r4', run_seq: 4, status: 'completed',
    });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);
  });

  it('keeps it live from the feed, and writes a new handle onto its row there', async () => {
    queryClient.setQueryData(key, bots());
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({ event: 'thread_lifecycle', type: 'run_started', thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r4', run_seq: 4, status: 'running' });
    await flush();
    expect(getThreadAttention().running.has('t-bot')).toBe(true);
    conns[0].emit({ event: 'thread_lifecycle', type: 'run_settled', thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r4', run_seq: 4, status: 'completed' });
    await flush();
    expect(getThreadAttention().running.has('t-bot')).toBe(false);
    expect(getThreadAttention().unseen.has('t-bot')).toBe(true);

    conns[0].emit({ event: 'thread_lifecycle', type: 'thread_title', thread_id: 't-bot', workspace_id: 'ws-home', title: 'Ada', handle: 'ada-ops-2210' });
    await flush();
    const list = queryClient.getQueryData(key) as { threads: Array<{ handle: string }> };
    expect(list.threads[0].handle).toBe('ada-ops-2210');
  });

  it("reads the bots list again when another person renames a workspace bot, and not for any other thread's title", async () => {
    queryClient.setQueryData(key, bots());
    queryClient.setQueryData(queryKeys.bots.list(), []);
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({ event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    queryClient.setQueryData(queryKeys.bots.list(), []);

    conns[0].emit({ event: 'thread_lifecycle', type: 'thread_title', thread_id: 't-other', workspace_id: 'ws-home', title: 'Notes' });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(false);

    conns[0].emit({ event: 'thread_lifecycle', type: 'thread_title', thread_id: 't-bot', workspace_id: 'ws-home', title: 'Grace' });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);
  });

  it("reads a bot's calls again on a call, an answer, a run and an archive, and only while they are cached", async () => {
    const calls = queryKeys.workspaceBots.calls('b-sage');
    const post = (over: object) => ({
      event: 'thread_lifecycle', type: 'thread_post', thread_id: 't-chat', workspace_id: 'ws-acme',
      post: { post_id: 'p1', thread_id: 't-chat', author: { kind: 'member', user_id: 'u1', name: 'Bo' }, text: 'hi', to_bots: [], created_at: '2026-12-20T00:00:00Z', ...over },
    });
    const run = { event: 'thread_lifecycle', thread_id: 't-work', workspace_id: 'ws-acme', run_id: 'r1', run_seq: 1 };
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({ event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    const reads = async (event: Record<string, unknown>) => {
      queryClient.setQueryData(calls, { calls: [], older: null });
      conns[0].emit(event);
      await flush(400);
      return queryClient.getQueryState(calls)?.isInvalidated;
    };
    expect(await reads(post({}))).toBe(false);
    expect(await reads(post({ to_bots: [{ bot_id: 'b-sage', name: 'Sage', handle: 'sage' }] }))).toBe(true);
    expect(await reads(post({ author: { kind: 'bot', user_id: 'h', name: null, bot_id: 'b-sage' } }))).toBe(true);
    expect(await reads({ ...run, type: 'run_started', status: 'running' })).toBe(true);
    expect(await reads({ ...run, type: 'run_settled', status: 'completed' })).toBe(true);
    expect(await reads({ event: 'thread_lifecycle', type: 'thread_archived', thread_id: 't-work', workspace_id: 'ws-acme' })).toBe(true);
  });

  it("takes a deleted group chat's calls out of the calls held, older pages included", async () => {
    const calls = queryKeys.workspaceBots.calls('b-sage');
    const of = (post_id: string, thread_id: string) => ({ post_id, chat: { thread_id } });
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({ event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    queryClient.setQueryData(calls, { calls: [of('p2', 't-kept'), of('p1', 't-gone')], older: 'c1' });
    conns[0].emit({ event: 'thread_lifecycle', type: 'thread_deleted', thread_id: 't-gone', workspace_id: 'ws-acme' });
    await flush(400);
    expect(queryClient.getQueryData(calls)).toEqual({ calls: [of('p2', 't-kept')], older: 'c1' });
    expect(queryClient.getQueryState(calls)?.isInvalidated).toBe(true);
  });

  it("patches its row from a run's start without reading the bots list, which its settle reads", async () => {
    queryClient.setQueryData(key, bots());
    queryClient.setQueryData(queryKeys.bots.list(), []);
    startThreadLifecycleFeed(queryClient);
    await flush();
    conns[0].emit({ event: 'snapshot', as_of_seq: 3, oldest_included_unseen_seq: 0, live: [], unseen: [] });
    await flush(400);
    queryClient.setQueryData(queryKeys.bots.list(), []);

    conns[0].emit({ event: 'thread_lifecycle', type: 'run_started', thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r4', run_seq: 4, status: 'running' });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(false);
    const row = (queryClient.getQueryData(key) as { threads: Array<{ run_status: string; latest_run_seq: number }> }).threads[0];
    expect(row).toMatchObject({ run_status: 'running', latest_run_seq: 4 });

    // A snapshot that agrees with the patched row reads nothing either.
    conns[0].emit({
      event: 'snapshot', as_of_seq: 4, oldest_included_unseen_seq: 0, unseen: [],
      live: [{ thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r4', run_seq: 4, status: 'running', last_seen_run_seq: 2 }],
    });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(false);

    conns[0].emit({ event: 'thread_lifecycle', type: 'run_settled', thread_id: 't-bot', workspace_id: 'ws-home', run_id: 'r4', run_seq: 4, status: 'completed' });
    await flush(400);
    expect(queryClient.getQueryState(queryKeys.bots.list())?.isInvalidated).toBe(true);
  });
});
