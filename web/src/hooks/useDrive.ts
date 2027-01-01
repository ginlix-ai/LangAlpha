import { useCallback, useEffect, useEffectEvent } from 'react';
import { keepPreviousData, useInfiniteQuery, useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { refreshDriveComments } from '@/lib/artifactCache';
import { ApiError } from '@/api/client';
import {
  clearHistory,
  copyEntry,
  driveErrorType,
  explainVersion,
  getAttribution,
  getChanges,
  getEntry,
  getEntryById,
  getRecord,
  getSpaces,
  getVersionText,
  listEntries,
  listMemos,
  listTrash,
  listVersions,
  makeFolder,
  moveEntry,
  purgeTrash,
  restoreTrash,
  restoreVersion,
  saveFile,
  setMemo,
  trashEntry,
  undoSave,
  type MemoChange,
} from '@/api/drive';
import { retryUnlessClientError } from '@/api/errors';
import type { FileBody } from '@/pages/ChatAgent/components/filePanel/fileBody';
import { driveBodyKey } from '@/pages/Drive/driveBody';
import type { DriveClearShown, DriveEntry, DriveMemoQuery, DriveRecordItem, DriveSpace, DriveVersionText } from '@/types/drive';

/** How often the page asks what changed while it is in view. */
export const CHANGES_POLL_MS = 5_000;

/** The ref the person's own space is addressed by, which every person has. */
export const PERSONAL_SPACE = 'personal';

/** The ref a space is addressed by: `personal` for the person's own, else its id. */
export function spaceRef(space: Pick<DriveSpace, 'id' | 'kind'>): string {
  return space.kind === 'personal' ? PERSONAL_SPACE : space.id;
}

/** How a link names a space: the personal one by leaving it out, any other by its id. */
export function spaceLink(space: Pick<DriveSpace, 'id' | 'kind'>): string | null {
  return space.kind === 'personal' ? null : space.id;
}

/** The ref of the space a link names (`spaceLink`): null is the person's own. */
export function refOfLink(link: string | null): string {
  return link ?? PERSONAL_SPACE;
}

export function useDriveSpaces(enabled = true) {
  return useQuery({
    queryKey: queryKeys.drive.spaces(),
    queryFn: getSpaces,
    staleTime: 30_000,
    enabled,
  });
}

/** A folder's children; a folder that is gone answers 404, which the page shows. */
function driveListQuery(space: string, path: string) {
  return {
    queryKey: queryKeys.drive.list(space, path),
    queryFn: () => listEntries(space, path),
    staleTime: 15_000,
    retry: retryUnlessClientError,
  };
}

export function useDriveList(space: string | null, path: string) {
  return useQuery({ ...driveListQuery(space ?? '', path), enabled: !!space });
}

/**
 * Reads a folder ahead of showing it, so the page can change crumbs and rows
 * in one frame. Settles when the listing is in (or failed, which the folder
 * then shows); one still fresh is not read again.
 */
export function usePrefetchDriveList() {
  const qc = useQueryClient();
  return useCallback((space: string, path: string) => qc.prefetchQuery(driveListQuery(space, path)), [qc]);
}

/** Every folder in the space, for the Move to picker. */
export function useDriveFolders(space: string | null, enabled: boolean) {
  return useQuery({
    queryKey: queryKeys.drive.folders(space ?? ''),
    queryFn: async () => (await listEntries(space!, '', true)).filter((e) => e.kind === 'folder'),
    enabled: !!space && enabled,
    staleTime: 15_000,
  });
}

/**
 * One entry by its path. `seed` is the same entry as a listing already read
 * it: shown until the entry's own read lands, so an opened file's header and
 * marks are whole on the first frame rather than filling in under the reader.
 */
export function useDriveEntry(space: string | null, path: string | null, seed?: DriveEntry) {
  return useQuery({
    queryKey: queryKeys.drive.entry(space ?? '', path ?? ''),
    queryFn: () => getEntry(space!, path!),
    enabled: !!space && !!path,
    placeholderData: seed,
    staleTime: 15_000,
    retry: retryUnlessClientError,
  });
}

/**
 * Where an entry is now, by its id: asked only once its old path is gone, to
 * follow a file renamed or moved while nothing showing it was listening.
 */
export function useDriveEntryById(space: string | null, id: string | null) {
  return useQuery({
    queryKey: queryKeys.drive.entryById(space ?? '', id ?? ''),
    queryFn: () => getEntryById(space!, id!),
    enabled: !!space && !!id,
    staleTime: 0,
    retry: retryUnlessClientError,
  });
}

export function useDriveVersions(space: string | null, entryId: string | null, enabled = true) {
  return useQuery({
    queryKey: queryKeys.drive.versions(space ?? '', entryId ?? ''),
    queryFn: () => listVersions(space!, entryId!),
    enabled: !!space && !!entryId && enabled,
    staleTime: 15_000,
  });
}

/** Where a space's keys carry the space. */
const spaceAt = queryKeys.drive.space('').length - 1;

/** Every memo in the space, a page at a time, in the order and with the filters asked for. */
export function useDriveMemos(space: string | null, query: DriveMemoQuery) {
  return useInfiniteQuery({
    queryKey: queryKeys.drive.memos(space ?? '', query),
    queryFn: ({ pageParam }) => listMemos(space!, query, pageParam),
    initialPageParam: null as string | null,
    getNextPageParam: (page) => page.next,
    enabled: !!space,
    staleTime: 15_000,
    // The last pages stay up while a filter or the order changes, never from
    // another space: its memos under this one's title would open this one's
    // file at their path.
    placeholderData: (last, lastQuery) => (lastQuery?.queryKey[spaceAt] === space ? last : undefined),
  });
}

/**
 * A file's record, newest first, a page at a time. A page the server ran out
 * of time counting lines for is read again, each read counting further.
 */
export function useDriveRecord(space: string | null, entryId: string | null) {
  return useInfiniteQuery({
    queryKey: queryKeys.drive.record(space ?? '', entryId ?? ''),
    queryFn: ({ pageParam }) => getRecord(space!, entryId!, pageParam),
    initialPageParam: null as string | null,
    getNextPageParam: (page) => page.next,
    enabled: !!space && !!entryId,
    staleTime: 15_000,
    refetchInterval: (query) => (query.state.data?.pages.some((page) => page.counting) ? 2_000 : false),
  });
}

/** How many items past the page asked for the record reads on for unasked, as the CLI does. */
export const CHANGE_READ_MAX = 1000;

/**
 * How the loaded record ends. `cut`: the oldest item is a version of a change
 * an older page may hold more of, so its row, which totals its versions, is
 * not whole yet. `readOn`: that row reaches back to the item at `askedAt`,
 * the last of the newest page the person asked for, so the rest of it is read
 * unasked, up to `CHANGE_READ_MAX` items past that page; the next ask reads
 * as far again. A row some other page ends inside, another change or a later
 * part of this one past an event, waits to be asked for, so one ask reads one
 * row on and never the whole history.
 */
export function recordEnd(
  items: readonly DriveRecordItem[],
  hasOlder: boolean,
  askedAt: number,
): { cut: boolean; readOn: boolean } {
  const last = items.at(-1);
  if (!hasOlder || last?.type !== 'version' || !last.change_id) return { cut: false, readOn: false };
  let run = 0;
  for (let i = items.length - 1; i >= 0; i--) {
    const item = items[i];
    if (item.type !== 'version' || item.change_id !== last.change_id) break;
    run++;
  }
  return { cut: true, readOn: askedAt >= items.length - run && items.length - 1 - askedAt < CHANGE_READ_MAX };
}

/**
 * The server reading text out of a PDF or Word file can outlast one request;
 * it answers `unavailable` with when to ask again, which is waited out a few
 * times. Anything else it refused stands.
 */
function retryWhileExtracting(count: number, err: Error): boolean {
  return count < 4 && driveErrorType(err) === 'unavailable';
}

function extractingDelay(count: number, err: Error): number {
  const after = err instanceof ApiError ? err.retryAfter : null;
  return Math.min(15_000, after && after > 0 ? after * 1000 : 2000 * (count + 1));
}

/**
 * Whether a version's text came from other bytes than those it was asked for:
 * a save folded into the head rewrites its bytes under the same seq, and the
 * text is asked for by seq alone.
 */
export function textMoved(text: DriveVersionText | undefined, sha: string | undefined): boolean {
  return !!text && !!sha && text.sha256 !== sha;
}

/**
 * Whether any of these texts came from other bytes than its source named.
 * Each new mismatch asks the source again, and every answer the source gives
 * (a retry after a failed ask included) reads the texts still apart again,
 * since the source can answer the bytes it named before (a fold and its
 * undo), which leaves the text's key, and so its query, as it was. A reread
 * answering the same bytes is no new mismatch, so it asks nothing further
 * until the source answers again: one round per distinct answer.
 */
export function useTextsApart(
  source: { refetch: () => Promise<unknown>; dataUpdatedAt: number },
  reads: { read: { data: DriveVersionText | undefined; refetch: (options?: { cancelRefetch?: boolean }) => Promise<unknown> }; sha: string | undefined }[],
): boolean {
  const moved = reads.filter(({ read, sha }) => textMoved(read.data, sha));
  const answered = moved.map(({ read, sha }) => `${sha}:${read.data!.sha256}`).join();
  // Read at call time, so only a text still apart is asked for, and one whose
  // key the source's answer moved joins the read already under way.
  const reread = useEffectEvent(() => {
    for (const { read } of moved) void read.refetch({ cancelRefetch: false });
  });
  const refetchSource = source.refetch;
  useEffect(() => {
    if (answered) void refetchSource();
  }, [answered, refetchSource]);
  const sourceAnswered = source.dataUpdatedAt;
  useEffect(() => {
    if (sourceAnswered) reread();
  }, [sourceAnswered]);
  return moved.length > 0;
}

/**
 * One version's text, cached by the bytes it came from. A read the server
 * failed at is one it tries again later, so that answer alone goes stale and
 * is asked for again on the next visit, as does one that came from other bytes.
 */
export function useDriveVersionText(space: string | null, entryId: string | null, name: string, version: { seq: number; sha: string } | null) {
  return useQuery({
    queryKey: queryKeys.drive.versionText(space ?? '', entryId ?? '', name, version?.seq ?? 0, version?.sha ?? ''),
    queryFn: () => getVersionText(space!, entryId!, version!.seq),
    enabled: !!space && !!entryId && !!version,
    staleTime: (query) => {
      const data = query.state.data;
      if (textMoved(data, query.queryKey.at(-1) as string)) return 0;
      return data?.status === 'failed' ? 60_000 : Infinity;
    },
    gcTime: 5 * 60_000,
    retry: retryWhileExtracting,
    retryDelay: extractingDelay,
  });
}

/**
 * Which version wrote each line of a memo's head, cached by the head: its seq
 * as well as its bytes, since a restore can bring back an earlier head's
 * bytes under a new version.
 */
export function useDriveAttribution(space: string | null, entryId: string | null, head: { seq: number; sha: string } | null) {
  return useQuery({
    queryKey: queryKeys.drive.attribution(space ?? '', entryId ?? '', head?.seq ?? 0, head?.sha ?? ''),
    queryFn: () => getAttribution(space!, entryId!),
    enabled: !!space && !!entryId && !!head,
    staleTime: Infinity,
    gcTime: 5 * 60_000,
    retry: retryWhileExtracting,
    retryDelay: extractingDelay,
  });
}

/** The newest `limit` trash items; a larger limit is the next page, the current one kept on screen meanwhile. */
export function useDriveTrash(space: string | null, limit: number, enabled = true) {
  return useQuery({
    queryKey: queryKeys.drive.trashPage(space ?? '', limit),
    queryFn: () => listTrash(space!, limit),
    enabled: !!space && enabled,
    staleTime: 15_000,
    placeholderData: keepPreviousData,
  });
}

/**
 * Every change to a space reads its lists, entries, versions and trash again,
 * and the usage. The entries at and under `gone` (a path moved or trashed) are
 * only marked stale: read now, while the page still shows them, they would
 * answer 404 before the page has moved on.
 */
export function invalidateDriveSpace(queryClient: QueryClient, space: string, gone?: string) {
  const entryKey = queryKeys.drive.entry(space, '').slice(0, -1);
  const isGone = (key: readonly unknown[]) => {
    if (gone === undefined || key.length !== entryKey.length + 1 || !entryKey.every((k, i) => key[i] === k)) return false;
    const path = key[entryKey.length];
    return typeof path === 'string' && (path === gone || path.startsWith(`${gone}/`));
  };
  void queryClient.invalidateQueries({ queryKey: queryKeys.drive.space(space), predicate: (q) => !isGone(q.queryKey) });
  if (gone !== undefined) void queryClient.invalidateQueries({ queryKey: queryKeys.drive.space(space), predicate: (q) => isGone(q.queryKey), refetchType: 'none' });
  void queryClient.invalidateQueries({ queryKey: queryKeys.drive.spaces() });
  void queryClient.invalidateQueries({ queryKey: queryKeys.drive.keptNowAll });
}

/**
 * A change to the space in view. The request names its space in what it is
 * sent with, and both the call and what follows it read that: a request
 * runs (after a pause offline) and settles as the hook's latest render wrote
 * it, which by then may be for another space, where the same path is
 * another file.
 */
function useSpaceMutation<V, R>(
  space: string | null,
  run: (space: string, vars: V) => Promise<R>,
  then: {
    landed?: (space: string, vars: V, data: R) => void;
    settled?: (space: string, vars: V, failed: boolean) => void;
  },
) {
  const m = useMutation({
    mutationFn: ({ at, vars }: { at: string; vars: V }) => run(at, vars),
    onSuccess: (data, { at, vars }) => then.landed?.(at, vars, data),
    onSettled: (_data, err, { at, vars }) => then.settled?.(at, vars, !!err),
  });
  return {
    mutateAsync: (vars: V) => m.mutateAsync({ at: space!, vars }),
    isPending: m.isPending,
    variables: m.variables?.vars,
  };
}

export function useDriveMutations(space: string | null) {
  const queryClient = useQueryClient();
  const settle = (at: string) => invalidateDriveSpace(queryClient, at);
  /** Settles a change that took the entry at `path` away; refused, nothing went. */
  const settleGone = (at: string, path: string, failed: boolean) => invalidateDriveSpace(queryClient, at, failed ? undefined : path);
  // A file going to the trash, coming back or purged takes its comments out
  // of every chat's queue and the list markers, or puts them back.
  const settleTrash = (at: string) => {
    settle(at);
    refreshDriveComments(queryClient);
  };
  const mkdir = useSpaceMutation(space, makeFolder, { settled: settle });
  // `toSpace` names another space only when it is one: the same space is the move or copy it always was.
  const elsewhere = (at: string, toSpace?: string) => (toSpace && toSpace !== at ? toSpace : undefined);
  /** Settles the other space a move or copy reached; answers it, or undefined when it stayed in `at`. */
  const settleElsewhere = (at: string, toSpace?: string) => {
    const other = elsewhere(at, toSpace);
    if (other) settle(other);
    return other;
  };
  const move = useSpaceMutation(
    space,
    (at, { from, to, toSpace }: { from: string; to: string; toSpace?: string }) => moveEntry(at, from, to, { toSpace: elsewhere(at, toSpace) }),
    {
      settled: (at, { from, toSpace }, failed) => {
        settleGone(at, from, failed);
        // The original went to the trash, which takes its comments with it.
        if (settleElsewhere(at, toSpace) && !failed) refreshDriveComments(queryClient);
      },
    },
  );
  const copy = useSpaceMutation(
    space,
    (at, { from, to, toSpace, keepBoth }: { from: string; to: string; toSpace?: string; keepBoth?: boolean }) =>
      copyEntry(at, from, to, { toSpace: elsewhere(at, toSpace), keepBoth }),
    {
      settled: (at, { toSpace }) => {
        settle(at);
        settleElsewhere(at, toSpace);
      },
    },
  );
  const trash = useSpaceMutation(space, trashEntry, {
    settled: (at, path, failed) => {
      settleGone(at, path, failed);
      refreshDriveComments(queryClient);
    },
  });
  // `from` is the space the item was deleted in, for an Undo pressed after
  // the person moved on: the id means nothing in the space then in view.
  const restore = useSpaceMutation(
    space,
    (at, { trashId, from }: { trashId: string; from?: string }) => restoreTrash(from ?? at, trashId),
    { settled: (at, { from }) => settleTrash(from ?? at) },
  );
  const purge = useSpaceMutation(space, (at, trashId?: string) => purgeTrash(at, trashId), { settled: settleTrash });
  const restoreTo = useSpaceMutation(
    space,
    (at, { entryId, seq }: { entryId: string; seq: number }) => restoreVersion(at, entryId, seq),
    { settled: settle },
  );
  const memo = useSpaceMutation(
    space,
    (at, { entryId, change }: { entryId: string; change: MemoChange }) => setMemo(at, entryId, change),
    { settled: settle },
  );
  const undo = useSpaceMutation(
    space,
    (at, { entryId, ifMatch }: { entryId: string; ifMatch: string | null }) => undoSave(at, entryId, ifMatch),
    { settled: settle },
  );
  // Moves the entry's change cursor and leaves a `clear` event in its record.
  // The versions it took may be named by the entry's attribution, so that
  // and the text read out of them go too.
  const clear = useSpaceMutation(
    space,
    (at, { entryId, shown }: { entryId: string; shown: DriveClearShown }) => clearHistory(at, entryId, shown),
    {
      landed: (at, { entryId }) => {
        void queryClient.resetQueries({ queryKey: queryKeys.drive.attributionOf(at, entryId) });
        void queryClient.resetQueries({ queryKey: queryKeys.drive.versionTextOf(at, entryId) });
      },
      settled: settle,
    },
  );
  const explain = useSpaceMutation(
    space,
    (at, { entryId, seq, note }: { entryId: string; seq: number; note: string }) => explainVersion(at, entryId, seq, note),
    { settled: settle },
  );
  return { mkdir, move, copy, trash, restore, purge, restoreTo, setMemo: memo, undo, clear, explain };
}

export interface SaveVars {
  path: string;
  /** The file as the editor loaded it: what its body is cached under. */
  entry: Pick<DriveEntry, 'id' | 'sha256' | 'name' | 'is_text' | 'size'>;
  text: string;
  ifMatch: string;
  sitting: string;
  /** Why, on a memo: kept with the version this save makes. */
  note?: string | null;
  /** The server is busy holding other uploads; the save goes again by itself. */
  onBusy?: () => void;
}

/**
 * Saves an editor's text over the version it loaded. The bytes just written
 * are the head's, so the viewer takes them from the save rather than reading
 * them back, and the entry takes the server's answer.
 */
export function useSaveDriveFile(space: string) {
  const queryClient = useQueryClient();
  return useSpaceMutation(
    space,
    (at, { path, text, ifMatch, sitting, note, onBusy }: SaveVars) =>
      saveFile(at, path, new Blob([text]), { ifMatch, sitting, note, onBusy }),
    {
      landed: (at, { path, entry, text }, saved) => {
        const prior = queryClient.getQueryData<FileBody>(driveBodyKey(at, entry, entry.sha256 ?? ''));
        if (prior && saved.sha256) {
          queryClient.setQueryData<FileBody>(
            driveBodyKey(at, saved, saved.sha256),
            { ...prior, content: text, version: saved.sha256 },
          );
        }
        queryClient.setQueryData(queryKeys.drive.entry(at, path), saved);
        invalidateDriveSpace(queryClient, at);
      },
    },
  );
}

/** One answer from the change feed, kept as the query's data so its cursor is where the next ask starts. */
interface ChangeBatch {
  cursor: number;
  entries: DriveEntry[];
  resync: boolean;
  /**
   * The cursor moved past the one asked from. With no entries, the change
   * has none behind it (the trash emptied, the sweep's trims), so the space
   * is read again and there is nothing to follow.
   */
  moved: boolean;
}

/**
 * Follows the space's change feed while the page is in view, so what the
 * agent writes shows up without a reload. It starts from the space's
 * `change_seq` as `/spaces` read it, so nothing between that read and the
 * first poll is missed; with no cursor yet, a cursor past the end answers
 * with the current one and nothing to apply. Each batch that changed
 * anything reads the space again and hands the changed entries to
 * `onChanged`; a cursor that moved with no entries (the trash emptied in
 * another tab) reads the space and the comments of its files again. A feed
 * that lost its place (`resync`: too many changes, or a purge past the
 * cursor) hands over no entries, since they are not the whole story: the
 * refetch of the listing, the open file and the trash is.
 */
export function useDriveChanges(
  space: string | null,
  startSeq: number | null,
  onChanged: (entries: DriveEntry[], resync: boolean) => void,
) {
  const queryClient = useQueryClient();
  const tell = useEffectEvent(onChanged);
  const key = queryKeys.drive.changes(space ?? '');
  const { data } = useQuery({
    queryKey: key,
    queryFn: async (): Promise<ChangeBatch> => {
      // A failed poll leaves the last batch in place, so the next asks from the same cursor.
      const since = queryClient.getQueryData<ChangeBatch>(key)?.cursor ?? startSeq;
      const found = await getChanges(space!, since ?? Number.MAX_SAFE_INTEGER);
      return since === null
        ? { cursor: found.cursor, entries: [], resync: false, moved: false }
        : { ...found, moved: found.cursor !== since };
    },
    enabled: !!space,
    refetchInterval: CHANGES_POLL_MS,
    // A hidden tab asks nothing, and catches up at once when it is shown again.
    refetchIntervalInBackground: false,
    refetchOnWindowFocus: 'always',
    // A server restarting answers 404 or 502 for a moment; the next tick asks
    // again, and a feature turned off for good shows in the page's own reads.
    retry: false,
    // A cursor belongs to the page that read it: a page opened later starts
    // from its own read of the spaces.
    gcTime: 0,
  });

  useEffect(() => {
    if (!space || !data) return;
    if (!data.resync && data.entries.length === 0) {
      if (data.moved) {
        invalidateDriveSpace(queryClient, space);
        // A purge names no entry and takes its file's comments with it.
        refreshDriveComments(queryClient);
      }
      return;
    }
    invalidateDriveSpace(queryClient, space);
    // A file saved, trashed or restored elsewhere (an agent, another tab)
    // moves its comments' queues, markers and default chat.
    refreshDriveComments(queryClient);
    // Who wrote a memo's lines is kept by its head, which a clear of its
    // earlier versions from elsewhere leaves as it was.
    if (data.resync) {
      void queryClient.invalidateQueries({ queryKey: queryKeys.drive.attributions(space) });
    } else {
      for (const e of data.entries) {
        void queryClient.invalidateQueries({ queryKey: queryKeys.drive.attributionOf(space, e.id) });
      }
    }
    tell(data.resync ? [] : data.entries, data.resync);
  }, [data, space, queryClient]);
}
