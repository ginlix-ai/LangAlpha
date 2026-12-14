/**
 * Threads by their handles (`launch-plan-4821`), and handles by their
 * threads. A thread's handle, for display, comes from every thread row the
 * query cache has (the sidebar's lists, a bot's threads, a thread read on its
 * own; `cachedThreadRow`). A handle's thread is the server's to say: handles
 * are unique per person, so another member's thread in a shared workspace can
 * carry one of the person's own handles, and the server prefers the person's
 * own and refuses an ambiguous match. The cache answers only with a row that
 * says it is the person's own; anything else is asked, once per handle, and a
 * handle the server does not know stays unresolved.
 */
import { useSyncExternalStore } from 'react';
import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { cachedThreadRow, threadRowsOf, type CachedThreadRow } from '@/lib/threadListCache';
import { isThreadRowsKey } from '@/lib/threadRowActions';
import { retryUnlessClientError } from '@/api/errors';
import type { ThreadHandleHit, User } from '@/types/api';
import { getThreadByHandle } from '../utils/api';
import { threadDetailQuery } from '../utils/threadQueries';
import { threadHandleKey } from '../utils/threadHandleShape';

/** A row a handle can be read off: it names its workspace and has a handle. */
const handled = (row: CachedThreadRow): boolean => typeof row.workspace_id === 'string' && !!row.handle;

/**
 * The thread a handle names, from the threads the cache holds, only where the
 * answer is certain: a row of the person's own thread with that handle, which
 * the server answers first. Only a shared workspace's row says whose it is
 * (`shared.created_by`, the starter a handle is drawn for); no other row
 * proves it, since a list without that block may be from an older server.
 */
function cachedHit(qc: QueryClient, key: string): ThreadHandleHit | undefined {
  const me = qc.getQueryData<User>(queryKeys.user.me())?.user_id;
  if (!me) return undefined;
  const row = cachedThreadRow(qc, (r) => handled(r) && threadHandleKey(r.handle!) === key
    && r.shared?.created_by?.user_id === me);
  return row && {
    thread_id: row.thread_id,
    workspace_id: row.workspace_id as string,
    handle: row.handle!,
    title: row.title ?? null,
  };
}

/**
 * Each thread's handle, as the rows the cache holds carry them: one index per
 * client, made the first time a row needs it, watching the cache once from
 * then on and built again at most once per change to a thread entry. Every
 * row reads it, so a transcript of a few hundred hand-offs neither watches
 * the cache per row nor scans it per row. The first row naming a thread wins,
 * as `cachedThreadRow` finds it.
 */
interface HandleIndex {
  subscribe: (changed: () => void) => () => void;
  handleOf: (threadId: string) => string;
}

const indexes = new WeakMap<QueryClient, HandleIndex>();

function handleIndex(qc: QueryClient): HandleIndex {
  const known = indexes.get(qc);
  if (known) return known;
  const listeners = new Set<() => void>();
  let index: Map<string, string> | null = null;
  qc.getQueryCache().subscribe((event) => {
    if (!isThreadRowsKey(event.query.queryKey)) return;
    index = null;
    listeners.forEach((listener) => listener());
  });
  const build = () => {
    const built = new Map<string, string>();
    for (const [, data] of qc.getQueriesData<unknown>({ queryKey: queryKeys.threads.all })) {
      const rows = threadRowsOf(data);
      const candidates = rows.length === 0 && isThreadRecord(data) ? [data] : rows;
      for (const row of candidates) {
        if (row && handled(row) && !built.has(row.thread_id)) built.set(row.thread_id, row.handle!);
      }
    }
    return built;
  };
  const made: HandleIndex = {
    subscribe: (changed) => {
      listeners.add(changed);
      return () => listeners.delete(changed);
    },
    handleOf: (threadId) => (index ??= build()).get(threadId) ?? '',
  };
  indexes.set(qc, made);
  return made;
}

function isThreadRecord(data: unknown): data is CachedThreadRow {
  return !!data && typeof data === 'object' && typeof (data as { thread_id?: unknown }).thread_id === 'string';
}

const watchNothing = () => () => {};

/**
 * A thread's handle as the rows the cache holds carry it, read again when an
 * entry holding thread rows changes ('' for none known, and for no thread,
 * which watches nothing). Render must not read the cache itself, or the React
 * Compiler keeps its first answer.
 */
function useCachedHandle(threadId: string | null | undefined): string {
  const qc = useQueryClient();
  const index = threadId ? handleIndex(qc) : null;
  return useSyncExternalStore(
    index ? index.subscribe : watchNothing,
    () => (index && threadId ? index.handleOf(threadId) : ''),
  );
}

/** How long a handle's answer stays fresh: the thread it names can be
 *  deleted, or shared with the person or no longer. */
const HANDLE_ANSWER_FRESH = 5 * 60_000;

/** How the by-handle read is asked: once per handle while its answer is
 *  fresh. A refusal (404 included) is not retried. */
export function threadByHandleQuery(handle: string) {
  const key = threadHandleKey(handle);
  return {
    queryKey: queryKeys.threadHandles.one(key),
    queryFn: ({ signal }: { signal: AbortSignal }) => getThreadByHandle(key, signal),
    staleTime: HANDLE_ANSWER_FRESH,
    retry: retryUnlessClientError,
  };
}

/**
 * The thread a handle names (`hit`), whether the handle is known to name none
 * the person reaches (`missing`: the server answered 404), and whether the
 * read failed otherwise (`failed`: offline, a 5xx), which says nothing about
 * the handle. All are empty while it is not yet asked or being asked. Asks
 * the server only when `enabled` and no row of the person's own carries it.
 */
export function useThreadHandleLookup(
  handle: string | null,
  enabled = true,
): { hit: ThreadHandleHit | null; missing: boolean; failed: boolean } {
  const qc = useQueryClient();
  const key = handle ? threadHandleKey(handle) : '';
  // The person's own row answers at once, kept as the read's data while it
  // is fresh.
  const { data, isError } = useQuery({
    ...threadByHandleQuery(key),
    enabled: enabled && !!key,
    initialData: () => (key ? cachedHit(qc, key) : undefined),
  });
  if (!key) return { hit: null, missing: false, failed: false };
  return { hit: data ?? null, missing: data === null, failed: isError && !data };
}

/** The thread a handle names, or null while it is not known to name one. */
export function useThreadByHandle(handle: string | null, enabled = true): ThreadHandleHit | null {
  return useThreadHandleLookup(handle, enabled).hit;
}

/** How long a thread read only for its handle stays fresh: a handle is
 *  written once, when the thread is titled. */
const HANDLE_READ_FRESH = 5 * 60_000;

/**
 * A thread's handle, '' where it has none (yet, or on a deployment without
 * handles), and for no thread. A thread no list in the cache holds is read on
 * its own; a handle the feed writes later reaches it there
 * (`patchThreadHandle`).
 */
export function useThreadHandle(threadId: string | null | undefined): string {
  const listed = useCachedHandle(threadId);
  const { data } = useQuery({
    ...threadDetailQuery(threadId ?? ''),
    enabled: !!threadId && !listed,
    staleTime: HANDLE_READ_FRESH,
  });
  return listed || data?.handle || '';
}
