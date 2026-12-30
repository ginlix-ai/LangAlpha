/**
 * User thread-events feed client: one SSE connection per tab (mounted at the
 * authenticated shell) driving the lifecycle store for EVERY thread — the
 * push channel that makes dispatched/backgrounded runs visible without any
 * chat view mounted.
 *
 * Connection policy (thread-lifecycle v6 §2.3): forever-resubscribe. A
 * connection that lived ≥30s counts as healthy → instant re-attach (covers
 * the server's 600s duration cap); anything shorter backs off exponentially
 * to 30s. pagehide/freeze abort the stream (never hold a socket through
 * bfcache); pageshow/visibilitychange resume it.
 *
 * Restart safety: `start()`/`stop()` bump a GENERATION counter and the loop
 * re-checks it after every suspension point. Auth churn (sign-out → sign-in)
 * therefore cannot leave a zombie loop reconnecting beside the live one, and a
 * dying loop cannot abort or null the live loop's connection.
 *
 * NOTE (layering wart, deliberate): imports streamFetch/getAuthHeaders from
 * pages/ChatAgent/utils/api/transport — the one implementation of the SSE
 * parser + pre-expiry token refresh. Duplicating that subtle logic in lib/
 * would be worse than a lib→pages import.
 */
import type { QueryClient } from '@tanstack/react-query';
import shellParts from 'virtual:packs/shell';
import { markThreadArchived } from '@/lib/deletedThreads';
import { dropBotCalls } from '@/lib/botCallsCache';
import { mergeNamespaced } from '@/packs/merge';
import { reportCaughtError } from '@/lib/sentry';
import { isCacheOnlyMeta, queryKeys } from '@/lib/queryKeys';
import { PING_STREAM_BEAT_MS } from '@/lib/streamSilence';
import { kindOf } from '@/lib/artifactKind';
import { ALL, refreshArtifactComments, refreshArtifactRecord, refreshArtifactThreads, refreshEveryArtifact } from '@/lib/artifactCache';
import { threadFieldMutationKey } from '@/lib/threadFieldMutations';
import { createEmitter } from '@/lib/emitter';
import { takePromptSuggestion } from '@/lib/promptSuggestions';
import { applyCommandProgressFrame } from '@/lib/jobProgress/events';
import { applyPostFileEvent, applyThreadPostEvent } from '@/lib/threadPosts';
import { dropThreadFromViews, patchThreadHandle, patchThreadTitle, threadRowsOf } from '@/lib/threadListCache';
import { isArchivedThreadsKey, isThreadRowsKey, patchThreadRows } from '@/lib/threadRowActions';
import {
  applySharedWorkspaceEvent,
  isCachedSharedWorkspace,
  isSharedWorkspaceEvent,
  refreshSharedFiles,
  resyncSharedWorkspaces,
  tellSharedThreadDeleted,
  type SharedWorkspaceEvent,
} from '@/lib/sharedWorkspaceFeed';
import {
  getAuthHeaders,
  streamFetch,
} from '@/pages/ChatAgent/utils/api/transport';
import type { ArtifactCommentEvent, ArtifactRecordEvent, Speed, Thread } from '@/types/api';
import { reconcilePendingApprovals, refreshPendingApprovals } from '@/lib/cliApprovals/reconcile';
import { applyComputerHealthEvent, applyComputerStatusEvent, resyncComputers } from '@/pages/ChatAgent/utils/computerStatusFeed';
import { computerWaitOver, endComputerWait, rereadComputerWaits } from './computerWait';
import { invalidateVaultFanout } from '@/hooks/mcpFanout';
import { reconcilePendingVendorTerms, refreshPendingVendorTerms } from '@/lib/vendorTerms/reconcile';
import {
  getLifecycleQueryClient,
  listenForSeenElsewhere,
  markWatchedThreadSeen,
  setLifecycleQueryClient,
} from './seen';
import {
  applyFeedEvent,
  applySnapshot,
  getActiveThreadId,
  isLiveRunStatus,
  pruneThread,
  seedFromListRows,
  type SnapshotFrame,
} from './store';

/**
 * The packs' own feed events, `<pack>.<name>`, from the build's packs: only a
 * server that runs a pack publishes its events, so the table needs no filter
 * by the packs the server offers.
 */
const PACK_FEED_EVENTS = mergeNamespaced(
  'feedEvents',
  shellParts.map(({ pack, part }) => ({ pack, entries: part.feedEvents })),
);
const failedPackEvents = new Set<string>();

/** Reported once per type: a handler that fails fails on every event. */
function reportPackFeedFailure(type: string, err: unknown): void {
  if (failedPackEvents.has(type)) return;
  failedPackEvents.add(type);
  console.error(`[threadLifecycleFeed] the handler for "${type}" failed`, err);
  reportCaughtError(err, { pack: type.slice(0, type.indexOf('.')), pack_feed_event: type });
}

/**
 * A pack's handler for its own event. One that throws, or returns a promise
 * that rejects, is reported and the feed reads on.
 */
function runPackFeedEvent(type: string, raw: Record<string, unknown>): void {
  const handler = Object.hasOwn(PACK_FEED_EVENTS, type) ? PACK_FEED_EVENTS[type] : undefined;
  const queryClient = handler && getLifecycleQueryClient();
  if (!handler || !queryClient) return;
  try {
    const returned = handler(raw, { queryClient });
    if (returned instanceof Promise) returned.catch((err: unknown) => reportPackFeedFailure(type, err));
  } catch (err) {
    reportPackFeedFailure(type, err);
  }
}

const FEED_URL = '/api/v1/users/me/thread-events';
const HEALTHY_CONNECTION_MS = 30_000;
const BACKOFF_START_MS = 1_000;
const BACKOFF_MAX_MS = 30_000;
const INVALIDATE_DEBOUNCE_MS = 300;

interface ClientState {
  started: boolean;
  /** Bumped by every start/stop; the running loop's claim on this client. */
  generation: number;
  suspended: boolean;
  abort: AbortController | null;
  resume: (() => void) | null;
  backoffMs: number;
  pendingWorkspaces: Set<string>;
  /** Armed at every connection attach; the connection's first snapshot
   * consumes it and upgrades its invalidate to the whole 'threads' prefix —
   * events may have been missed while detached (frozen tab, backend restart,
   * 600s cap) and the feed has no replay. */
  resyncOnSnapshot: boolean;
  pendingFullInvalidate: boolean;
  /** The vault generation this connection's last snapshot carried; undefined until
   *  its first, which the resync covers. A later snapshot that moved it means
   *  the server's subscription lapsed and a `vault_changed` was lost. */
  vaultGeneration: string | null | undefined;
  /** An automation joined or left a thread's line since the last flush. */
  pendingAutomations: boolean;
  pendingBotConversations: boolean;
  /** A call to a bot was made or answered, or a run moved, since the last
   *  flush, while a calls page is cached to show it. */
  pendingBotCalls: boolean;
  /** Since the last flush a turn settled or a thread was deleted, either of
   *  which may be work a bot handed off. */
  pendingBotUsage: boolean;
  /** A turn ended in a shared workspace since the last flush: the shared
   *  list says per workspace whether one is unread, so it is read again. */
  pendingSharedUnread: boolean;
  invalidateTimer: ReturnType<typeof setTimeout> | null;
  unsubscribeCache: (() => void) | null;
  detachWindow: (() => void) | null;
}

// globalThis-anchored like the store: HMR must not spawn a second connection.
const ANCHOR = '__langalpha_thread_lifecycle_feed__';
const globalAnchor = globalThis as typeof globalThis & {
  [ANCHOR]?: ClientState;
};
const client: ClientState =
  globalAnchor[ANCHOR] ??
  (globalAnchor[ANCHOR] = {
    started: false,
    generation: 0,
    suspended: false,
    abort: null,
    resume: null,
    backoffMs: BACKOFF_START_MS,
    pendingWorkspaces: new Set(),
    resyncOnSnapshot: false,
    pendingFullInvalidate: false,
    vaultGeneration: undefined,
    pendingAutomations: false,
    pendingBotConversations: false,
    pendingBotCalls: false,
    pendingBotUsage: false,
    pendingSharedUnread: false,
    invalidateTimer: null,
    unsubscribeCache: null,
    detachWindow: null,
  });

/** Backoff nap that `stop()`/suspend can cut short through the loop's signal. */
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(finish, ms);
    function finish(): void {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolve();
    }
    signal.addEventListener('abort', finish);
  });
}

/** invalidateQueries only refetches enabled observers, and the nav tree's
 * page-0 lists observe cache-only (`enabled: false`) — a stale marking alone
 * leaves them frozen until the user navigates into the workspace. Fetch the
 * invalidated ones a {@link CACHE_ONLY_META} observer vouches for.
 *
 * One voucher is enough: a key's observers all share its arguments, and
 * unrelated disabled observers do attach to these keys — a parked ChatView
 * holds one on its own workspace's list — so demanding unanimity would
 * refreeze exactly the lists this exists to thaw. */
function refetchCacheOnlyLists(qc: QueryClient, queryKey: readonly unknown[]): void {
  for (const query of qc.getQueryCache().findAll({ queryKey })) {
    // state.isInvalidated, not the `stale` filter: with observers attached
    // isStale() reads their results, and a disabled observer never reports
    // stale, so the filter matches none of these.
    if (!query.state.isInvalidated) continue;
    // An enabled observer means invalidateQueries already refetched it.
    if (query.isActive()) continue;
    if (!query.observers.some((o) => isCacheOnlyMeta(o.options.meta))) continue;
    void query.fetch().catch(() => {});
  }
}

function refreshBotConversation(threadId: string): void {
  const qc = getLifecycleQueryClient();
  if (!qc) return;
  const read = () => qc.getQueryData(queryKeys.threads.botConversations());
  const hasConversation = () => threadRowsOf(read()).some((row) => row.thread_id === threadId);
  if (hasConversation()) {
    client.pendingBotConversations = true;
    return;
  }

  // A pending list read may introduce a new bot even when older rows are cached.
  // Wait for it to identify the thread before scheduling a fresh read.
  const pending = qc.getQueryCache().find({ queryKey: queryKeys.bots.list(), exact: true });
  const generation = client.generation;
  if (pending?.state.fetchStatus === 'fetching') {
    void pending.promise?.then(() => {
      if (client.generation !== generation || !hasConversation()) return;
      client.pendingBotConversations = true;
      scheduleInvalidate();
    }, () => { /* A failed read installed no stale conversation. */ });
  }
}

/**
 * A bot's conversation starting a run: its cached row takes the run's state
 * and seq from the event, so the bots list is not read again for it (every
 * start of every bot chat would read it). True when a row was there to take
 * it; the settle reads the list, debounced, for the words and counts.
 */
function patchBotConversationStart(evt: { thread_id: string; status?: string | null; run_seq?: number | null }): boolean {
  const qc = getLifecycleQueryClient();
  if (!qc || !evt.status) return false;
  const key = queryKeys.threads.botConversations();
  const rows = threadRowsOf(qc.getQueryData(key));
  if (!rows.some((row) => row.thread_id === evt.thread_id)) return false;
  const seq = typeof evt.run_seq === 'number' ? evt.run_seq : undefined;
  qc.setQueryData<{ threads: Thread[] }>(key, (data) => data && {
    ...data,
    threads: data.threads.map((row) => (row.thread_id !== evt.thread_id ? row : {
      ...row,
      run_status: evt.status ?? row.run_status,
      ...(seq !== undefined && seq > (row.latest_run_seq ?? 0) ? { latest_run_seq: seq } : {}),
    })),
  });
  return true;
}

/** A calls page is cached, so an event that may move one of its calls has
 *  something to read again. */
function hasCallsPage(): boolean {
  return !!getLifecycleQueryClient()?.getQueryCache().find({ queryKey: queryKeys.workspaceBots.allCalls(), exact: false });
}

/** Whether a `thread_post` may be a call to a bot or a bot's answer. */
function isCallOrAnswer(raw: Record<string, unknown>): boolean {
  const post = raw.post as { author?: { kind?: string }; to_bots?: unknown[] | null } | undefined;
  return post?.author?.kind === 'bot' || !!post?.to_bots?.length;
}

/** Debounced list invalidation: a settle burst (parallel dispatched runs)
 * coalesces into one refetch per touched workspace + the recent lists. */
function scheduleInvalidate(workspaceId?: string | null): void {
  if (workspaceId) client.pendingWorkspaces.add(workspaceId);
  if (client.invalidateTimer) return;
  client.invalidateTimer = setTimeout(() => {
    client.invalidateTimer = null;
    const qc = getLifecycleQueryClient();
    if (!qc) return;
    const full = client.pendingFullInvalidate;
    client.pendingFullInvalidate = false;
    // Only the bots list refills the conversation rows (model, turn count
    // and dates). Invalidating the cache-only thread rows cannot refresh them.
    if (full || client.pendingBotConversations) {
      client.pendingBotConversations = false;
      void qc.invalidateQueries({ queryKey: queryKeys.bots.list() });
    }
    const automations = client.pendingAutomations;
    client.pendingAutomations = false;
    // Named by no event, so every bot's calls: only the page on screen reads.
    if (full || client.pendingBotCalls) {
      client.pendingBotCalls = false;
      void qc.invalidateQueries({ queryKey: queryKeys.workspaceBots.allCalls() });
    }
    const botUsage = client.pendingBotUsage;
    client.pendingBotUsage = false;
    if (client.pendingSharedUnread) {
      client.pendingSharedUnread = false;
      void qc.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.list() });
    }
    const workspaces = [...client.pendingWorkspaces];
    client.pendingWorkspaces.clear();
    if (full) {
      // Reconnect resync: one prefix-wide invalidate subsumes the scoped ones.
      void qc.invalidateQueries({ queryKey: queryKeys.threads.all });
      refetchCacheOnlyLists(qc, queryKeys.threads.all);
      // The automation announcements have no replay either, and a wait that
      // started while detached would otherwise stay unseen until its poll.
      void qc.invalidateQueries({ queryKey: queryKeys.automations.all });
      refreshEveryArtifact(qc);
      return;
    }
    for (const ws of workspaces) {
      void qc.invalidateQueries({ queryKey: queryKeys.threads.byWorkspace(ws) });
      refetchCacheOnlyLists(qc, queryKeys.threads.byWorkspace(ws));
    }
    void qc.invalidateQueries({ queryKey: queryKeys.threads.recentAll() });
    // A run starting may be work a bot just handed off, which its bot's list
    // (keyed by bot, not workspace) shows. Only the lists on screen refetch.
    void qc.invalidateQueries({ queryKey: queryKeys.threads.byBotAll() });
    // Only the bot's chat on screen reads.
    if (botUsage) void qc.invalidateQueries({ queryKey: queryKeys.threads.botUsageAll() });
    // A wait starting or ending moves the whole automations family: the chat
    // notice, the list and the run feed. Any other turn may be a scheduled
    // run, which the feed shows and stops polling for once a second page is
    // loaded.
    void qc.invalidateQueries({
      queryKey: automations ? queryKeys.automations.all : queryKeys.automations.runs(),
    });
  }, INVALIDATE_DEBOUNCE_MS);
}

const notifications = createEmitter<Record<string, unknown>>();

/**
 * Hear the payloads that may carry a notification: every `run_started` (a
 * background one holds its start) and every `notification`. An event to act
 * on once, not state: a reconnect replays none, losing only that alert.
 */
export const subscribeFeedNotifications = notifications.subscribe;

function tellNotification(raw: Record<string, unknown>): void {
  try {
    notifications.emit(raw);
  } catch {
    // A surface failing must not drop the feed.
  }
}

/** A summary written while its thread sat idle (`thread_compacted`). */
export interface ThreadCompacted {
  threadId: string;
  originalMessageCount: number;
  summaryText: string;
}

const compactions = createEmitter<ThreadCompacted>();

/**
 * Hear the summaries written while a thread sat idle, which no stream
 * carries: a view showing the thread draws one as its own /compact's answer
 * is drawn. An event, not state: one missed is read on the next load.
 */
export const subscribeThreadCompactions = compactions.subscribe;

function onFeedEvent(raw: Record<string, unknown>): void {
  const eventName = raw.event as string | undefined;
  if (eventName === 'snapshot') {
    const snap = raw as unknown as SnapshotFrame;
    applySnapshot(snap);
    const qc = getLifecycleQueryClient();
    if (qc) {
      reconcilePendingApprovals(qc, snap.pending_approvals, client.resyncOnSnapshot);
      reconcilePendingVendorTerms(qc, snap.pending_vendor_terms, client.resyncOnSnapshot);
    }
    const vaultGen = snap.vault_generation ?? null;
    if (
      qc &&
      client.vaultGeneration !== undefined &&
      vaultGen !== null &&
      vaultGen !== client.vaultGeneration
    ) {
      invalidateVaultFanout(qc);
    }
    // A null after a count is a failed read, not a reset.
    if (vaultGen !== null || client.vaultGeneration === undefined) {
      client.vaultGeneration = vaultGen;
    }
    if (client.resyncOnSnapshot) {
      client.resyncOnSnapshot = false;
      client.pendingFullInvalidate = true;
      scheduleInvalidate();
      const qc = getLifecycleQueryClient();
      if (qc) {
        void resyncSharedWorkspaces(qc);
        // A `thread_post` missed while detached.
        void qc.invalidateQueries({ queryKey: queryKeys.threadPosts.all });
        resyncComputers(qc);
        // A wait that ended while detached.
        void rereadComputerWaits(qc);
        // A `vault_changed` missed while detached would leave Secrets stale.
        invalidateVaultFanout(qc);
      }
      return;
    }
    // A bot's conversation the snapshot sees differently from the bots list
    // (a live run in another state or ended, or a newer run) moved with its
    // events unheard; the snapshot's live set holds every interrupted run too: only the bots list refills that row, and its words.
    const live = new Map((snap.live ?? []).map((entry) => [entry.thread_id, entry.status]));
    const seqs = new Map([...(snap.live ?? []), ...(snap.unseen ?? [])].map((entry) => [entry.thread_id, entry.run_seq]));
    if (qc && threadRowsOf(qc.getQueryData(queryKeys.threads.botConversations())).some((row) =>
      (live.has(row.thread_id)
        ? live.get(row.thread_id) !== row.run_status
        : isLiveRunStatus(row.run_status ?? '') || row.run_status === 'interrupted')
      || (seqs.get(row.thread_id) ?? 0) > (row.latest_run_seq ?? 0))) {
      client.pendingBotConversations = true;
    }
    // Scope the refetch to the workspaces the frame actually touches — a
    // bare scheduleInvalidate() only reaches the 'recent' list, which makes
    // the periodic reconcile a no-op on the chat page.
    const touched = new Set<string>();
    for (const entry of [...(snap.live ?? []), ...(snap.unseen ?? [])]) {
      if (entry.workspace_id) touched.add(entry.workspace_id);
    }
    if (touched.size) {
      for (const ws of touched) scheduleInvalidate(ws);
    } else {
      scheduleInvalidate();
    }
    return;
  }
  if (eventName !== 'thread_lifecycle') return; // 'timeout' → loop re-attaches
  if (isSharedWorkspaceEvent(raw.type as string | undefined)) {
    const qc = getLifecycleQueryClient();
    if (qc) applySharedWorkspaceEvent(qc, raw as SharedWorkspaceEvent);
    return;
  }

  const evt = raw as {
    type?: string;
    thread_id?: string;
    workspace_id?: string | null;
    run_id?: string | null;
    title?: string | null;
    /** The thread's handle, on a title event that drew or replaced one. */
    handle?: string | null;
    pinned?: boolean | null;
    subagents_allowed?: boolean | null;
    llm_model?: string;
    reasoning_effort?: string | null;
    speed?: Speed | null;
    updated_at?: string | null;
  };
  switch (evt.type) {
    case 'thread_list_changed':
      scheduleInvalidate(evt.workspace_id);
      return;
    case 'thread_compacted': {
      if (evt.thread_id) {
        try {
          compactions.emit({
            threadId: evt.thread_id,
            originalMessageCount: typeof raw.original_message_count === 'number' ? raw.original_message_count : 0,
            summaryText: typeof raw.summary_text === 'string' ? raw.summary_text : '',
          });
        } catch {
          // A view failing must not drop the feed.
        }
      }
      return;
    }
    case 'prompt_suggestion':
      if (evt.thread_id) takePromptSuggestion(evt.thread_id, raw);
      return;
    case 'run_started':
    case 'run_settled': {
      applyFeedEvent(raw as Parameters<typeof applyFeedEvent>[0]);
      // A start patches its bot conversation's row; a settle, or a start of
      // one the cache does not hold yet, reads the bots list (debounced).
      if (evt.thread_id && !(evt.type === 'run_started' && patchBotConversationStart({
        thread_id: evt.thread_id,
        status: raw.status as string | null | undefined,
        run_seq: raw.run_seq as number | null | undefined,
      }))) refreshBotConversation(evt.thread_id);
      // A bot's work on a call starting or ending; the event names no bot.
      if (hasCallsPage()) client.pendingBotCalls = true;
      // Any other run takes the place of the one that waits, whose own late
      // start says nothing new.
      if (evt.type === 'run_started') endWait(evt.thread_id, (waiting) => waiting !== evt.run_id);
      scheduleInvalidate(evt.workspace_id);
      // Settled while the user is looking at the thread: stamp seen so the
      // dot never appears for a watched finish.
      if (
        evt.type === 'run_settled' &&
        evt.thread_id &&
        evt.run_id &&
        evt.thread_id === getActiveThreadId()
      ) {
        markWatchedThreadSeen(evt.thread_id, evt.run_id);
      }
      if (evt.type === 'run_settled') {
        client.pendingBotUsage = true;
        const qc = getLifecycleQueryClient();
        if (qc) refreshSharedFiles(qc, evt.workspace_id);
        if (qc && isCachedSharedWorkspace(qc, evt.workspace_id)) client.pendingSharedUnread = true;
      }
      // A background run's start carries its notification. After the store
      // has the run, so a listener reading it sees the run it is told about.
      if (evt.type === 'run_started') tellNotification(raw);
      return;
    }
    // The turn that waited for its computer will not run: a day passed, or
    // it was stopped elsewhere.
    case 'turn_wait_ended': {
      const qc = getLifecycleQueryClient();
      if (qc && evt.thread_id) computerWaitOver(qc, evt.thread_id, evt.run_id);
      return;
    }
    // A run's end the server decided to tell the user about. The store needs
    // nothing from it: the run_settled before it already moved the thread.
    case 'notification':
      tellNotification(raw);
      return;
    case 'thread_title': {
      const qc = getLifecycleQueryClient();
      // An empty title is a real payload — clearing a title publishes "" —
      // so gate on presence, not truthiness.
      if (qc && evt.thread_id && evt.title != null) {
        // updated_at versions the event: a delayed generated-title event must
        // not overwrite a manual rename that already landed in the cache.
        patchThreadTitle(qc, evt.thread_id, evt.title, evt.updated_at ?? undefined);
      }
      // A handle drawn with the title, or real words replacing a placeholder.
      if (qc && evt.thread_id && evt.handle) patchThreadHandle(qc, evt.thread_id, evt.handle);
      // A bot's conversation is titled with its name: a workspace bot renamed
      // by another of its editors, whose bots list row only a read of the
      // list renames.
      if (evt.thread_id) {
        refreshBotConversation(evt.thread_id);
        if (client.pendingBotConversations) scheduleInvalidate();
      }
      return;
    }
    // Pin hint: pin state lives only in list rows (the snapshot frame has no
    // is_pinned), so without this a pin in another tab never reaches the
    // sidebar. Patch the flag in place for the cache-only lists, then refetch
    // for the server's pinned-first ordering.
    case 'thread_pinned': {
      const qc = getLifecycleQueryClient();
      if (qc && evt.thread_id && typeof evt.pinned === 'boolean') {
        const tid = evt.thread_id;
        const pinned = evt.pinned;
        patchThreadRows<Thread>(
          qc,
          evt.workspace_id ? queryKeys.threads.byWorkspace(evt.workspace_id) : queryKeys.threads.all,
          (rows) => (rows.some((t) => t.thread_id === tid)
            ? rows.map((t) => (t.thread_id === tid ? { ...t, is_pinned: pinned } : t))
            : rows),
        );
      }
      scheduleInvalidate(evt.workspace_id);
      return;
    }
    // Subagents switch flipped, here or in another tab. The open thread's
    // detail is read again rather than patched: events can trail a later flip
    // made in this tab, and the row is the only order that holds. While a
    // save of any field there is still out from this tab, a read now would
    // flicker its control back, so the row is only marked stale and that
    // save's settle reads it.
    case 'thread_subagents': {
      const qc = getLifecycleQueryClient();
      // null is a value here: the thread went back to following the default.
      if (qc && evt.thread_id && evt.subagents_allowed !== undefined) {
        const key = queryKeys.threads.detail(evt.thread_id);
        const cached = qc.getQueryData<Thread>(key);
        // A read in flight may have been answered before this change and
        // land over it, even when the cache agrees with the event for now,
        // so it is asked again (an invalidation restarts it). A row never
        // read (its read failed) is read now, since the switch shows nothing
        // until one lands; a thread no view has open has no query to read.
        const reading = qc.isFetching({ queryKey: key }) > 0;
        if (reading || !cached || (cached.subagents_allowed ?? null) !== evt.subagents_allowed) {
          const saving = qc.isMutating({ mutationKey: threadFieldMutationKey(evt.thread_id) }) > 0;
          void qc.invalidateQueries({ queryKey: key, ...(saving ? { refetchType: 'none' as const } : {}) });
        }
      }
      return;
    }
    // The thread's own effort or speed changed, here or in another tab.
    // Read again rather than patched, and only marked while a save there is
    // out, for the reasons `thread_subagents` gives.
    case 'thread_tuning': {
      const qc = getLifecycleQueryClient();
      // null is a value for both: the thread went back to following Settings.
      if (qc && evt.thread_id && evt.reasoning_effort !== undefined && evt.speed !== undefined) {
        const key = queryKeys.threads.detail(evt.thread_id);
        const cached = qc.getQueryData<Thread>(key);
        const reading = qc.isFetching({ queryKey: key }) > 0;
        const agrees = !!cached
          && (evt.llm_model === undefined || cached.llm_model === evt.llm_model)
          && (cached.reasoning_effort ?? null) === evt.reasoning_effort
          && (cached.speed ?? null) === evt.speed;
        if (reading || !agrees) {
          const saving = qc.isMutating({ mutationKey: threadFieldMutationKey(evt.thread_id) }) > 0;
          void qc.invalidateQueries({ queryKey: key, ...(saving ? { refetchType: 'none' as const } : {}) });
        }
      }
      return;
    }
    // Archive is a prune too: an archived row leaves the snapshot exactly like
    // a deleted one, so its retained observations (and unseen state) must go.
    case 'thread_deleted':
    case 'thread_archived': {
      const qc = getLifecycleQueryClient();
      const tid = evt.thread_id;
      const archived = evt.type === 'thread_archived';
      // A bot started over archives the conversations its calls link to.
      if (hasCallsPage()) client.pendingBotCalls = true;
      if (tid) {
        // Marked before the rows leave, for the nav tree's reveal to read as
        // they do, as a local archive does.
        if (archived) markThreadArchived(tid, true);
        // The debounced invalidate below brings the archived view its row.
        if (qc) {
          dropThreadFromViews(qc, tid, evt.workspace_id, { keepArchived: archived });
          if (!archived) {
            tellSharedThreadDeleted(qc, tid, evt.workspace_id);
            // A group chat's calls go with it.
            dropBotCalls(qc, (call) => call.chat.thread_id === tid);
          }
        } else {
          pruneThread(tid);
        }
      }
      // A bot's thread moves to its deleted ones.
      if (!archived) client.pendingBotUsage = true;
      scheduleInvalidate(evt.workspace_id);
      return;
    }
    // The reverse move: drop the row from cached archived views; the live
    // lists regain it via the invalidate refetch (which also re-seeds its
    // lifecycle fields — they were pruned when the archive event landed).
    case 'thread_unarchived': {
      if (evt.thread_id) markThreadArchived(evt.thread_id, false);
      const qc = getLifecycleQueryClient();
      if (qc && evt.thread_id) {
        const tid = evt.thread_id;
        patchThreadRows<Thread>(
          qc,
          evt.workspace_id ? queryKeys.threads.byWorkspace(evt.workspace_id) : queryKeys.threads.all,
          (rows) => (rows.some((t) => t.thread_id === tid) ? rows.filter((t) => t.thread_id !== tid) : rows),
          { skipKey: (key) => !isArchivedThreadsKey(key) },
        );
        refreshArtifactThreads(qc);
      }
      scheduleInvalidate(evt.workspace_id);
      return;
    }
    // An automation joined or left the line behind a thread's running turn:
    // the chat notice and the Automations page both read it through the
    // automations family, so refetch that. Debounced, since a firing that
    // queues behind another sends both events at once.
    case 'automation_waiting':
    case 'automation_waiting_ended': {
      client.pendingAutomations = true;
      scheduleInvalidate();
      return;
    }
    case 'cli_approval': {
      const qc = getLifecycleQueryClient();
      if (qc) refreshPendingApprovals(qc);
      return;
    }
    // A computer changed state with nobody here acting: a machine the user
    // brings connecting or dropping off, or a start or stop made elsewhere.
    case 'computer_status': {
      const qc = getLifecycleQueryClient();
      if (qc) applyComputerStatusEvent(qc, raw);
      return;
    }
    // A machine's helper reported why it cannot connect, or its crash count
    // grew, which leaves its status as it was: the lists are read again.
    case 'computer_health': {
      const qc = getLifecycleQueryClient();
      if (qc) applyComputerHealthEvent(qc);
      return;
    }
    // A secret was saved, replaced or deleted, here, in another tab or by a
    // computer's `la vault`: the Secrets list and MCP status read it again.
    case 'vault_changed': {
      const qc = getLifecycleQueryClient();
      if (qc) invalidateVaultFanout(qc);
      return;
    }
    // A vendor's terms became pending or were answered, here or elsewhere.
    case 'vendor_terms': {
      const qc = getLifecycleQueryClient();
      if (qc) void refreshPendingVendorTerms(qc);
      return;
    }
    case 'artifact_comment':
    case 'artifact': {
      const qc = getLifecycleQueryClient();
      const event = readArtifactEvent(raw);
      if (!qc || !event) return;
      const ref = { artifactId: event.artifact_id, workspaceId: event.workspace_id || null, kind: event.kind };
      // A file's comments changed: a send took them, an answer arrived, or
      // another tab edited or read one. Its comment layer, its counts and the
      // destination thread's deck read them again, or every deck when the
      // event names no thread: Mark all read can touch any of them.
      if (event.type === 'artifact_comment') refreshArtifactComments(qc, [ref], event.thread_id ?? ALL);
      // A file's record changed: published, updated, unshared, rebound.
      else refreshArtifactRecord(qc, ref);
      return;
    }
    // A member's call to a bot, or a bot's answer, in a shared thread.
    case 'thread_post': {
      const qc = getLifecycleQueryClient();
      if (qc) applyThreadPostEvent(qc, raw);
      if (isCallOrAnswer(raw) && hasCallsPage()) {
        client.pendingBotCalls = true;
        scheduleInvalidate();
      }
      return;
    }
    // A group chat's file was put in its workspace's folder.
    case 'thread_post_file': {
      const qc = getLifecycleQueryClient();
      if (qc) applyPostFileEvent(qc, raw);
      return;
    }
    case 'command_progress':
      // A job's live progress, in its call or handed off, and its end.
      applyCommandProgressFrame(raw);
      return;
    default:
      // A pack's own event, or one no handler knows, which is ignored.
      if (typeof evt.type === 'string') runPackFeedEvent(evt.type, raw);
      return;
  }
}

function endWait(threadId: string | null | undefined, isIt: (waitingRunId: string) => boolean): void {
  const qc = getLifecycleQueryClient();
  if (qc && threadId) endComputerWait(qc, threadId, isIt);
}

/**
 * An artifact event, or null for one that names no artifact. Read loosely
 * past the id, so an event missing a field still reads the file again.
 */
function readArtifactEvent(raw: Record<string, unknown>): ArtifactCommentEvent | ArtifactRecordEvent | null {
  const { type, artifact_id: artifactId } = raw;
  if (typeof artifactId !== 'string' || !artifactId) return null;
  const str = (value: unknown) => (typeof value === 'string' ? value : '');
  const common = {
    v: 1 as const,
    artifact_id: artifactId,
    workspace_id: str(raw.workspace_id),
    kind: kindOf(raw),
    path: str(raw.path),
  };
  if (type === 'artifact_comment') {
    return {
      ...common,
      type,
      thread_id: str(raw.thread_id) || null,
      comment_ids: Array.isArray(raw.comment_ids) ? raw.comment_ids.filter((id): id is string => typeof id === 'string') : [],
    };
  }
  if (type === 'artifact') {
    return { ...common, type, shared: raw.shared === true, latest_seq: typeof raw.latest_seq === 'number' ? raw.latest_seq : 0 };
  }
  return null;
}

/** Seed the store from every thread-list response (rows carry lifecycle
 * fields) — cold caches first, then each future success via subscription.
 * The bots' conversations count: their rows seed each bot's run state in the
 * sidebar. */
function attachCacheSeeding(qc: QueryClient): void {
  const seedFromData = (data: unknown): void => {
    const rows = threadRowsOf(data);
    if (rows.length) seedFromListRows(rows);
  };
  for (const [, data] of qc.getQueriesData<unknown>({ queryKey: queryKeys.threads.all })) {
    seedFromData(data);
  }
  client.unsubscribeCache = qc.getQueryCache().subscribe((event) => {
    if (event.type !== 'updated' || event.action?.type !== 'success') return;
    if (!isThreadRowsKey(event.query.queryKey)) return;
    seedFromData(event.query.state.data);
  });
}

function attachWindowHandlers(): void {
  const suspend = (): void => {
    if (client.suspended) return;
    client.suspended = true;
    client.abort?.abort();
  };
  const resume = (): void => {
    if (!client.suspended) return;
    client.suspended = false;
    client.resume?.();
  };
  const onVisibility = (): void => {
    if (document.visibilityState === 'visible') resume();
  };
  window.addEventListener('pagehide', suspend);
  window.addEventListener('freeze', suspend);
  window.addEventListener('pageshow', resume);
  document.addEventListener('visibilitychange', onVisibility);
  const detachSeen = listenForSeenElsewhere();
  client.detachWindow = () => {
    detachSeen();
    window.removeEventListener('pagehide', suspend);
    window.removeEventListener('freeze', suspend);
    window.removeEventListener('pageshow', resume);
    document.removeEventListener('visibilitychange', onVisibility);
  };
}

/**
 * The reconnect loop for one generation. Every suspension point re-checks
 * `client.generation` before touching shared state: a stale loop returns
 * instead of reconnecting, and its abort controller — loop-local, published
 * to `client.abort` only for the window it owns — is released by identity so
 * it can never null the live loop's connection.
 */
async function runLoop(gen: number): Promise<void> {
  while (client.generation === gen) {
    if (client.suspended) {
      let release!: () => void;
      const resumed = new Promise<void>((r) => {
        release = r;
      });
      client.resume = release;
      await resumed;
      if (client.resume === release) client.resume = null;
      continue; // generation + suspension re-checked at the loop top
    }

    const controller = new AbortController();
    client.abort = controller; // generation is current — no await since the check
    client.resyncOnSnapshot = true; // this connection's first snapshot resyncs
    client.vaultGeneration = undefined;
    const attachedAt = Date.now();
    try {
      try {
        const headers = await getAuthHeaders();
        if (client.generation !== gen) return;
        await streamFetch(
          FEED_URL,
          {
            method: 'GET',
            headers: { Accept: 'text/event-stream', ...headers },
            signal: controller.signal,
          },
          onFeedEvent,
          undefined,
          { beatMs: PING_STREAM_BEAT_MS },
        );
      } catch {
        // Non-2xx (auth churn, backend restart) → backoff below.
      }
      if (client.generation !== gen) return;
      if (client.suspended) continue; // reconnect instantly on resume
      const lived = Date.now() - attachedAt;
      if (lived >= HEALTHY_CONNECTION_MS) {
        client.backoffMs = BACKOFF_START_MS; // healthy (incl. 600s cap) → instant
      } else {
        const jitter = Math.random() * 0.3 * client.backoffMs;
        await sleep(client.backoffMs + jitter, controller.signal);
        if (client.generation !== gen) return;
        client.backoffMs = Math.min(client.backoffMs * 2, BACKOFF_MAX_MS);
      }
    } finally {
      if (client.abort === controller) client.abort = null;
    }
  }
}

/** Idempotent; called from the authenticated shell mount. */
export function startThreadLifecycleFeed(queryClient: QueryClient): void {
  setLifecycleQueryClient(queryClient);
  if (client.started) return;
  client.started = true;
  attachCacheSeeding(queryClient);
  attachWindowHandlers();
  void runLoop((client.generation += 1));
}

/** Shell unmount (logout route change): tear the connection down. */
export function stopThreadLifecycleFeed(): void {
  if (!client.started) return;
  client.started = false;
  // Invalidation, not a flag: the running loop bails at its next check and a
  // later start() owns a generation it can never confuse with this one.
  client.generation += 1;
  client.suspended = false;
  client.abort?.abort();
  client.resume?.();
  client.unsubscribeCache?.();
  client.unsubscribeCache = null;
  client.detachWindow?.();
  client.detachWindow = null;
  if (client.invalidateTimer) {
    clearTimeout(client.invalidateTimer);
    client.invalidateTimer = null;
  }
  client.pendingWorkspaces.clear();
  client.resyncOnSnapshot = false;
  client.vaultGeneration = undefined;
  client.pendingFullInvalidate = false;
  client.pendingBotConversations = false;
  client.pendingBotCalls = false;
  client.pendingBotUsage = false;
  client.pendingSharedUnread = false;
  client.backoffMs = BACKOFF_START_MS;
}
