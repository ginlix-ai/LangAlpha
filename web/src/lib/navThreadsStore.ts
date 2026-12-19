/**
 * Session-shared store of loaded thread lists per workspace ("Show more"
 * rows), used by every cached ChatView's nav panel — hook-local state would
 * let a panel that mounted before a folder was opened render it open-but-empty
 * until its own fetch landed. Page-session scoped: a reload starts fresh.
 *
 * Lives in lib (not the nav hook) so `threadRowActions.patchThreadRows` can
 * compose it: a thread row removed or rewritten in the query caches must not
 * survive here as a stale "Show more" extra.
 */
import { createEmitter } from '@/lib/emitter';

export interface ThreadRecord {
  thread_id: string;
  [key: string]: unknown;
}

export interface ThreadsData {
  threads: ThreadRecord[];
  loading: boolean;
  total?: number;
}

let _sharedWorkspaceThreads: Record<string, ThreadsData> = {};
const navThreadsEmitter = createEmitter();

// Cap on how many workspaces' thread lists the shared store retains. A long
// session paging through many workspaces would otherwise grow this unbounded;
// far above any realistic count of workspaces a user navigates in one session.
const MAX_WORKSPACE_THREAD_LISTS = 50;

/** Subscribe to store changes (useSyncExternalStore-compatible). */
export const subscribeNavThreads = navThreadsEmitter.subscribe;

// Stable snapshot: the same ref until a write replaces it, so useSyncExternalStore
// only re-renders on a real change.
export function getNavThreadsSnapshot(): Record<string, ThreadsData> {
  return _sharedWorkspaceThreads;
}

export function setSharedWorkspaceThreads(
  updater: (prev: Record<string, ThreadsData>) => Record<string, ThreadsData>,
): void {
  let next = updater(_sharedWorkspaceThreads);
  const keys = Object.keys(next);
  if (keys.length > MAX_WORKSPACE_THREAD_LISTS) {
    // Evict oldest (insertion-order) entries to bound a long multi-workspace
    // session; evicted lists are re-fetched on demand when revisited.
    next = { ...next };
    for (const k of keys.slice(0, keys.length - MAX_WORKSPACE_THREAD_LISTS)) delete next[k];
  }
  _sharedWorkspaceThreads = next;
  navThreadsEmitter.emit();
}

// Bumped by each reset, so a read begun before one can tell its rows belong
// to lists that are gone (another account's, or a filter since changed).
let _epoch = 0;

/** The store's current generation: a read compares it before writing back. */
export function navThreadsEpoch(): number {
  return _epoch;
}

// Drop all loaded thread lists. Mirrors resetStableNavOrder's session-reset role
// (page-session scoped); used on auth changes, when the sidebar's filter of the
// lists changes, and by tests to isolate the store.
export function resetSharedWorkspaceThreads(): void {
  _epoch += 1;
  _sharedWorkspaceThreads = {};
  navThreadsEmitter.emit();
}

// Forget one workspace's threads so a deleted workspace doesn't linger in the
// shared store. Called from the workspace delete path (alongside forgetStableNavOrder).
export function forgetSharedWorkspaceThreads(workspaceId: string): void {
  if (!(workspaceId in _sharedWorkspaceThreads)) return;
  const next = { ..._sharedWorkspaceThreads };
  delete next[workspaceId];
  _sharedWorkspaceThreads = next;
  navThreadsEmitter.emit();
}

/** Entries touched by patchNavThreadsRows, each with its value before the
 *  patch and the one the patch left, and the store generation they belong to. */
export interface NavThreadsStoreSnapshot {
  epoch: number;
  entries: Array<[string, ThreadsData, ThreadsData]>;
}

/** A snapshot that holds nothing to restore. */
export function emptyNavThreadsSnapshot(): NavThreadsStoreSnapshot {
  return { epoch: _epoch, entries: [] };
}

/**
 * Apply a row mapper to every retained workspace's list — the store-side half
 * of `patchThreadRows`. Mappers must be id-targeted (return the same array
 * when no row matches): the store isn't scoped by query key, so an
 * unconditional mapper would rewrite every workspace it retains. The entry's
 * total tracks row-count deltas the same way the cache pages' totals do.
 */
export function patchNavThreadsRows(
  mapRows: (rows: ThreadRecord[]) => ThreadRecord[],
): NavThreadsStoreSnapshot {
  const snapshot = emptyNavThreadsSnapshot();
  let next: Record<string, ThreadsData> | null = null;
  for (const [wsId, data] of Object.entries(_sharedWorkspaceThreads)) {
    const rows = data.threads;
    if (!Array.isArray(rows)) continue;
    const mapped = mapRows(rows);
    if (mapped === rows) continue;
    const delta = mapped.length - rows.length;
    const total = typeof data.total === 'number' && delta !== 0
      ? Math.max(0, data.total + delta)
      : data.total;
    const patched = { ...data, threads: mapped, total };
    snapshot.entries.push([wsId, data, patched]);
    (next ??= { ..._sharedWorkspaceThreads })[wsId] = patched;
  }
  if (next) {
    _sharedWorkspaceThreads = next;
    navThreadsEmitter.emit();
  }
  return snapshot;
}

/**
 * Take back, in an entry changed since the patch, only what the patch
 * changed: a row it removed goes back where it was, unless the entry holds it
 * again; in a row it rewrote, each field it set goes back while it still
 * holds the patch's value. What changed since (a title, another row) stays.
 * Null when there is nothing to take back.
 */
function undoPatchedRows(now: ThreadsData, before: ThreadsData, patched: ThreadsData): ThreadsData | null {
  if (!Array.isArray(now.threads)) return null;
  const left = new Map(patched.threads.map((row) => [row.thread_id, row]));
  const rows = now.threads.slice();
  let added = 0;
  let changed = false;
  before.threads.forEach((row, index) => {
    const after = left.get(row.thread_id);
    if (after === row) return;
    const at = rows.findIndex((r) => r.thread_id === row.thread_id);
    if (after === undefined) {
      if (at !== -1) return;
      rows.splice(Math.min(index, rows.length), 0, row);
      added += 1;
      changed = true;
    } else if (at !== -1) {
      const now = rows[at];
      let undone: ThreadRecord | null = null;
      for (const key of new Set([...Object.keys(row), ...Object.keys(after)])) {
        if (Object.is(after[key], row[key]) || !Object.is(now[key], after[key])) continue;
        (undone ??= { ...now })[key] = row[key];
      }
      if (undone) {
        rows[at] = undone;
        changed = true;
      }
    }
  });
  if (!changed) return null;
  const total = typeof now.total === 'number' ? now.total + added : now.total;
  return { ...now, threads: rows, total };
}

/** Restore entries captured by patchNavThreadsRows. Entries from before a
 *  reset stay out: they are lists read under another filter or account. One
 *  changed since the patch (a later patch, a page read) keeps that change
 *  and takes back only the rows the patch changed. */
export function restoreNavThreadsRows(snapshot: NavThreadsStoreSnapshot): void {
  if (!snapshot.entries.length || snapshot.epoch !== _epoch) return;
  let next: Record<string, ThreadsData> | null = null;
  for (const [wsId, data, patched] of snapshot.entries) {
    const now = _sharedWorkspaceThreads[wsId];
    if (!now) continue;
    const restored = now === patched ? data : undoPatchedRows(now, data, patched);
    if (restored) (next ??= { ..._sharedWorkspaceThreads })[wsId] = restored;
  }
  if (next) {
    _sharedWorkspaceThreads = next;
    navThreadsEmitter.emit();
  }
}
