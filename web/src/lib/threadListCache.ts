/**
 * Direct React Query cache patches for thread rows.
 *
 * A thread row lives in several cache-key variants at once (the sidebar's
 * page-sized `byWorkspace` keys, ThreadGallery's infinite key, dashboard
 * widget keys, `recent`, `detail`), so these helpers patch by prefix via
 * `getQueriesData` instead of targeting one key, and route every rewrite
 * through `threadRowActions` so the finite and infinite shapes are both
 * covered. setQueryData (not invalidate) keeps updates live — no refetch
 * round-trip — matching the `patchWorkspace` pattern in useNavigationData.
 */
import type { QueryClient } from '@tanstack/react-query';
import { refreshArtifactThreads } from '@/lib/artifactCache';
import { registerAuthReset } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { isArchivedThreadsKey, isGroupChatsKey, mapThreadCacheEntry, patchThreadRows } from '@/lib/threadRowActions';
import type { SearchThreadHit } from '@/api/search';
import { pruneThread } from '@/lib/threadLifecycle/store';
import type { Thread } from '@/types/api';

/**
 * Prepend a just-created thread into every cached list for its workspace so
 * the sidebar/gallery paint the row immediately, without waiting for the
 * reconcile refetch. No-op on lists that already contain the id (refetch won).
 */
export function insertOptimisticThread(queryClient: QueryClient, thread: Thread): void {
  patchThreadRows(
    queryClient,
    queryKeys.threads.byWorkspace(thread.workspace_id),
    (rows) => (rows.some((t) => t.thread_id === thread.thread_id) ? rows : [thread, ...rows]),
    {
      // Page 0 only — an infinite list's later pages are older slices.
      headOnly: true,
      // A just-created thread is never archived, so the gallery's archived
      // view (same prefix) must not receive it. A group chat goes only to the
      // group chat lists, and any other thread only to the others.
      skipKey: (key) => isArchivedThreadsKey(key) || isGroupChatsKey(key) !== !!thread.group_chat,
    },
  );
}

/**
 * Read a workspace's thread lists, the recent threads, the bots' lists and
 * the palette's search answers again once the server holds a change to one
 * of their rows.
 */
export function refreshThreadLists(queryClient: QueryClient, workspaceId: string): void {
  void queryClient.invalidateQueries({ queryKey: queryKeys.threads.byWorkspace(workspaceId) });
  void queryClient.invalidateQueries({ queryKey: queryKeys.threads.recentAll() });
  void queryClient.invalidateQueries({ queryKey: queryKeys.threads.searchAll() });
  // A bot's list holds threads of every workspace, and the change may have
  // taken this one's row out of it already (an archive), so all are read
  // again: a person has a few bots.
  void queryClient.invalidateQueries({ queryKey: queryKeys.threads.byBotAll() });
}

/**
 * A thread left the viewer's view: deleted, archived, or made private by a
 * colleague who started it. Its rows leave every cached list at once, since
 * the sidebar's page-0 observers are cache-only and an invalidate would not
 * reach them; comment destinations and each comment's `thread_hidden` are
 * read again, so a queued comment for it leaves Send all; the lifecycle store
 * forgets it. An archived row keeps its archived-view entries.
 */
export function dropThreadFromViews(
  queryClient: QueryClient,
  threadId: string,
  workspaceId: string | null | undefined,
  { keepArchived = false }: { keepArchived?: boolean } = {},
): void {
  patchThreadRows<Thread>(
    queryClient,
    workspaceId ? queryKeys.threads.byWorkspace(workspaceId) : queryKeys.threads.all,
    (rows) => (rows.some((t) => t.thread_id === threadId) ? rows.filter((t) => t.thread_id !== threadId) : rows),
    keepArchived ? { skipKey: isArchivedThreadsKey } : {},
  );
  refreshArtifactThreads(queryClient);
  pruneThread(threadId);
}

/**
 * A thread's handle into the cached rows and detail that hold the thread. A
 * handle is frozen once it has words, so there is no version to compare: the
 * server only sends one when it drew or replaced it.
 */
export function patchThreadHandle(queryClient: QueryClient, threadId: string, handle: string): void {
  const apply = <T extends Thread>(row: T): T => (row.handle === handle ? row : { ...row, handle });
  patchThreadRows(queryClient, queryKeys.threads.all, (rows) =>
    rows.some((t) => t.thread_id === threadId && t.handle !== handle)
      ? rows.map((t) => (t.thread_id === threadId ? apply(t) : t))
      : rows,
  );
  queryClient.setQueryData(
    queryKeys.threads.detail(threadId),
    (old: Thread | undefined) => (old ? apply(old) : old),
  );
}

/**
 * A thread's model, effort and fast mode, as a save on it answered, into
 * every cached row of it: the lists, a bot's conversation among them, whose
 * model and effort are the bot's. The detail moves with the save itself
 * (`useThreadFieldSave`).
 */
export function patchThreadTuning(
  queryClient: QueryClient,
  saved: Pick<Thread, 'thread_id' | 'llm_model' | 'reasoning_effort' | 'fast_mode'>,
): void {
  const fields = { llm_model: saved.llm_model, reasoning_effort: saved.reasoning_effort, fast_mode: saved.fast_mode };
  const differs = (t: Thread) => (Object.keys(fields) as (keyof typeof fields)[])
    .some((k) => fields[k] !== undefined && (t[k] ?? null) !== (fields[k] ?? null));
  const known = Object.fromEntries(Object.entries(fields).filter(([, v]) => v !== undefined));
  patchThreadRows(queryClient, queryKeys.threads.all, (rows) =>
    rows.some((t) => t.thread_id === saved.thread_id && differs(t))
      ? rows.map((t) => (t.thread_id === saved.thread_id ? { ...t, ...known } : t))
      : rows,
  );
}

/**
 * Apply a (generated or renamed) title to every cached thread list holding
 * the row, plus the detail entry and the hand-off cards' liveness reads.
 * Entries without the row are skipped — this never invents rows, only
 * rewrites titles in place, so list order and pagination are untouched.
 *
 * `updatedAt` is the title write's row timestamp (every server title write
 * bumps updated_at): a patch not newer than the cached row is dropped, so a
 * delayed generated-title feed event can't overwrite a manual rename that
 * already refreshed the cache. Without it the patch applies unconditionally
 * (local rename flows that already won the server race).
 *
 * `from` limits the patch to entries still showing that title, for a write
 * that undoes one of our own: an entry another writer has moved on since keeps
 * its newer title.
 */
export function patchThreadTitle(
  queryClient: QueryClient,
  threadId: string,
  title: string,
  updatedAt?: string,
  { from }: { from?: string } = {},
): void {
  const eventTs = updatedAt ? Date.parse(updatedAt) : NaN;
  const isStale = (row: Thread): boolean => {
    if (from !== undefined && row.title !== from) return true;
    if (Number.isNaN(eventTs) || !row.updated_at) return false;
    const rowTs = Date.parse(row.updated_at);
    return !Number.isNaN(rowTs) && eventTs <= rowTs;
  };
  // A search hit says whether its title is the thread's own (has_title), its
  // title otherwise standing for the first message: a title written here is.
  const apply = <T extends Thread>(row: T): T =>
    isStale(row)
      ? row
      : { ...row, title, ...('has_title' in row ? { has_title: !!title } : {}), ...(updatedAt ? { updated_at: updatedAt } : {}) };
  patchThreadRows(queryClient, queryKeys.threads.all, (rows) =>
    rows.some((t) => t.thread_id === threadId)
      ? rows.map((t) => (t.thread_id === threadId ? apply(t) : t))
      : rows,
  );
  queryClient.setQueryData(
    queryKeys.threads.detail(threadId),
    (old: Thread | undefined) => (old ? apply(old) : old),
  );
  // The hand-off cards' and the roster's liveness reads, rows with no
  // updated_at. A card stops reading once its run settles, so a title written
  // after that reaches it only from here. Unchanged entries return undefined,
  // which skips the write: returning the same rows would count as a fresh read
  // and restart the cards' poll timers. A cleared title is stored as null, as
  // the server reads it.
  queryClient.setQueriesData<{ liveness: LivenessRow[] }>(
    { queryKey: queryKeys.threads.dispatchLivenessAll() },
    (data) => {
      const matches = (r: LivenessRow) => r.thread_id === threadId && (from === undefined || (r.title ?? '') === from);
      if (!data?.liveness.some(matches)) return undefined;
      const liveness = data.liveness.map((r) => (matches(r) ? { ...r, title: title || null } : r));
      return { ...data, liveness };
    },
  );
}

type LivenessRow = { thread_id: string; title?: string | null };

const titleHolds = new Map<string, () => void>();
// A hold outlives the cache it watches: the next session's reads must not
// take a title a signed-out session was saving.
registerAuthReset(() => {
  for (const release of [...titleHolds.values()]) release();
});

/**
 * Keep a title being saved on the thread's cached rows until its write
 * answers. A list or detail read that went out before the rename answers with
 * the title the server held then, and landing it would put the old title back
 * for as long as the write is out (the gallery's first page, still loading
 * when the sidebar renames, did exactly that). So while held, a read that
 * lands is rewritten to the held title before anything renders it. Only
 * fetched results are rewritten: a patch (a generated title, a refusal's
 * restore) is someone else's word and stands. A later hold on the thread
 * replaces this one. The rename ends it once its write settles, before it reads
 * the lists again: `saved()` after a write that saved, `release()` after one
 * that failed.
 */
export function holdThreadTitle(
  queryClient: QueryClient,
  threadId: string,
  title: string,
): { saved: () => void; release: () => void } {
  titleHolds.get(threadId)?.();
  const retitle = (rows: Thread[]): Thread[] =>
    rows.some((t) => t.thread_id === threadId && t.title !== title)
      ? rows.map((t) => (t.thread_id === threadId ? { ...t, title } : t))
      : rows;
  // The hand-off cards' and the roster's liveness reads hold a cleared title
  // as null, as patchThreadTitle writes it. Undefined when nothing differs,
  // since writing the same rows would restart the cards' poll timers.
  const held = title || null;
  const reliven = (data: { liveness?: LivenessRow[] }) => {
    const rows = data.liveness ?? [];
    if (!rows.some((r) => r.thread_id === threadId && (r.title ?? null) !== held)) return undefined;
    return { ...data, liveness: rows.map((r) => (r.thread_id === threadId ? { ...r, title: held } : r)) };
  };
  // Set once the write has saved: the reads still out then, each by the
  // promise of its fetch, and only they.
  let draining: Map<string, Promise<unknown> | undefined> | null = null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const unsubscribe = queryClient.getQueryCache().subscribe((event) => {
    if (event.type !== 'updated') return;
    const { queryKey, queryHash, state } = event.query;
    if (queryKey[0] !== queryKeys.threads.all[0]) return;
    if (draining) {
      if (!draining.has(queryHash)) return;
      // An invalidation silently cancels an active query's read and fetches
      // again under the same hash. That read is after the write, so it is the
      // server's word, and the one this hold was for is gone.
      if (event.query.promise !== draining.get(queryHash)) {
        draining.delete(queryHash);
        if (draining.size === 0) release();
        return;
      }
    }
    if (event.action.type === 'success' && !event.action.manual) {
      const data = state.data as (Thread & { liveness?: LivenessRow[] }) | undefined;
      const next = data?.thread_id === threadId
        ? (data.title !== title ? { ...data, title } : undefined)
        : Array.isArray(data?.liveness)
          ? reliven(data)
          : mapThreadCacheEntry(data, retitle);
      if (next !== undefined) queryClient.setQueryData(queryKey, next);
    }
    if (draining && state.fetchStatus === 'idle') {
      draining.delete(queryHash);
      if (draining.size === 0) release();
    }
  });
  function release(saved = false) {
    if (saved && !draining) {
      // An invalidation cancels an active query's read and fetches again, but
      // a read with no observer (a prefetch, a list whose view has gone) keeps
      // going and would land the title from before the rename. Once the write
      // has saved, the hold lasts until the reads out at that moment settle.
      // A write that failed lets go at once: a read from before it is right.
      draining = new Map(
        queryClient.getQueryCache()
          .findAll({ queryKey: queryKeys.threads.all, fetchStatus: 'fetching' })
          .map((q) => [q.queryHash, q.promise]),
      );
      if (draining.size > 0) {
        timer = setTimeout(() => release(), 60_000);
        return;
      }
    }
    clearTimeout(timer);
    unsubscribe();
    if (titleHolds.get(threadId) === release) titleHolds.delete(threadId);
  }
  titleHolds.set(threadId, release);
  return { saved: () => release(true), release: () => release() };
}

/**
 * Apply a thread's share status to every cached thread list holding the row,
 * so the gallery's public-link badge follows a share made from anywhere.
 * Lists already in agreement are left untouched.
 */
export function patchThreadShared(queryClient: QueryClient, threadId: string, isShared: boolean): void {
  patchThreadRows<Thread & { is_shared?: boolean }>(queryClient, queryKeys.threads.all, (rows) =>
    rows.some((t) => t.thread_id === threadId && Boolean(t.is_shared) !== isShared)
      ? rows.map((t) => (t.thread_id === threadId ? { ...t, is_shared: isShared } : t))
      : rows,
  );
}

/**
 * Stamp a seen cursor onto every cached row of the thread; rows are re-seeded
 * into the lifecycle store, which owns the dot. The cursor only ever advances
 * (a stale patch can't resurrect a cleared dot).
 */
export function patchThreadSeen(
  queryClient: QueryClient,
  threadId: string,
  lastSeenSeq: number,
): void {
  patchThreadRows(queryClient, queryKeys.threads.all, (rows) =>
    rows.some((t) => t.thread_id === threadId)
      ? rows.map((t) =>
          t.thread_id === threadId
            ? { ...t, last_seen_run_seq: Math.max(Number(t.last_seen_run_seq ?? 0), lastSeenSeq) }
            : t,
        )
      : rows,
  );
}

/**
 * The rows a cache entry under the `threads` prefix holds: a plain list
 * (`{threads}`, the bots' conversations among them) or the gallery's infinite
 * query (`{pages: [{threads}]}`). Empty for anything else (a detail entry).
 * The palette's search keeps its thread hits under the prefix too, and a
 * hit's `title` is the first message when `has_title` is false.
 */
export function threadRowsOf(data: unknown): CachedThreadRow[] {
  if (Array.isArray(data)) return [];
  const shaped = data as { threads?: unknown; pages?: Array<{ threads?: CachedThreadRow[] } | null> } | null | undefined;
  if (Array.isArray(shaped?.pages)) return shaped.pages.flatMap((page) => page?.threads ?? []);
  return Array.isArray(shaped?.threads) ? (shaped.threads as CachedThreadRow[]) : [];
}

export type CachedThreadRow = Thread & Partial<Pick<SearchThreadHit, 'has_title'>>;

/**
 * The first thread the cache holds that `match` accepts: a row in any list
 * (threadRowsOf) or a thread read on its own.
 */
export function cachedThreadRow(
  qc: QueryClient,
  match: (row: CachedThreadRow) => boolean,
): CachedThreadRow | undefined {
  for (const [, data] of qc.getQueriesData<unknown>({ queryKey: queryKeys.threads.all })) {
    const rows = threadRowsOf(data);
    const candidates = rows.length === 0 && isThreadRecord(data) ? [data] : rows;
    const found = candidates.find((row) => !!row && match(row));
    if (found) return found;
  }
  return undefined;
}

function isThreadRecord(data: unknown): data is CachedThreadRow {
  return !!data && typeof data === 'object' && typeof (data as { thread_id?: unknown }).thread_id === 'string';
}

/** A thread's title from whatever the cache already holds: its detail, or a
 *  row in any list. A search hit with no title of its own carries the first
 *  message instead, which is not one. */
export function cachedThreadTitle(qc: QueryClient, threadId: string): string | undefined {
  const detail = qc.getQueryData<Thread>(queryKeys.threads.detail(threadId));
  if (detail?.thread_id === threadId && detail.title) return detail.title;
  for (const [, data] of qc.getQueriesData<unknown>({ queryKey: queryKeys.threads.all })) {
    const row = threadRowsOf(data).find((r) => r?.thread_id === threadId && r.has_title !== false);
    if (row?.title) return row.title;
  }
  return undefined;
}
