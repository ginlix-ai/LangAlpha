/**
 * A workspace file's record (its artifact), or a chart's, and the owner's
 * comments on it.
 *
 * A view reads the record by its target (`targetFor`), which answers null for
 * one never recorded, so any tab can ask without an error. The owner's own views of a
 * file make it (`useOwnedArtifact`), one get-or-create per file shared by
 * every view and by a write that needs the id (`useEnsureArtifact`). Writes
 * land the server's answer in the cache at once and read again what they
 * touched. The user feed's `artifact` and `artifact_comment` events
 * invalidate the same keys (`lib/artifactCache`), which is how another tab's
 * write or the agent's answer arrives without polling.
 */
import { useCallback, useEffect, useMemo } from 'react';
import { partialMatchKey, useIsMutating, useMutation, useQuery, useQueryClient, type QueryClient, type UseQueryResult } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { ALL, refreshArtifactComments, refreshArtifactRecord } from '@/lib/artifactCache';
import { artifactUnread, readAll, readThrough, unreadComments, type ArtifactUnread } from '@/lib/artifactCommentReads';
import { GRANT_RENEW_MARGIN_MS, MIN_RENEW_INTERVAL_MS, msUntilRenewal } from '@/lib/expiry';
import { NO_PAGE_LOADS, usePageLoads } from '@/lib/pageLoads';
import { isClientError, retryUnlessClientError } from '@/api/errors';
import { workspaceRelativePath } from '@/pages/ChatAgent/utils/agentPaths';
import {
  bindArtifact,
  createArtifactGrant,
  ensureArtifact,
  ensureDriveLink,
  findArtifact,
  getArtifact,
  getArtifactDestinations,
  getArtifactStatus,
  listArtifactComments,
  findDestinationThread,
  listDestinationThreads,
  listArtifactVersions,
  listQueuedArtifactComments,
  listSymbolCharts,
  markArtifactCommentRead,
  markArtifactCommentsRead,
  publishArtifact,
  setArtifactFileLeftOut,
  setArtifactKeepUpdated,
  unbindArtifact,
  setArtifactAudience,
  unshareArtifact,
} from '@/pages/ChatAgent/utils/api/artifacts';
import type {
  Artifact,
  ArtifactComment,
  ArtifactDestinations,
  ArtifactGrant,
  ArtifactStatus,
  ArtifactTarget,
  ArtifactVersion,
  DestinationThread,
  PublishArtifactRequest,
  QueuedArtifactComment,
  AudienceChoice,
  LinkShown,
} from '@/types/api';

/** A grant lasts 12h; keep the entry that long so a re-opened version does not mint again. */
const GRANT_GC_MS = 12 * 60 * 60_000;

/**
 * The version visitors see, or 0 when there is none. A page kept as a
 * dashboard goes on cutting versions for its owner, so its share's own can
 * sit behind the latest.
 */
export function sharedSeq(artifact: Pick<Artifact, 'shared' | 'latest_seq' | 'shared_seq'> | null | undefined): number {
  if (!artifact?.shared) return 0;
  return artifact.shared_seq ?? artifact.latest_seq;
}

/** The link as `artifact` shows it, for a write that opens files by it; nothing from a server that has no revision to compare. */
export function linkShown({ revision, audience = 'public', team_id: teamId }: Artifact): LinkShown | undefined {
  if (revision === undefined) return undefined;
  if (audience !== 'team') return { revision, audience };
  return teamId ? { revision, audience, team_id: teamId } : undefined;
}

/** The key a path is read under: the spelling the file routes answer for, so two spellings share one entry. */
export function artifactPathKey(path: string, root?: string | null): string {
  return workspaceRelativePath(path, root);
}

/**
 * Put a record the server answered into every entry that holds it: its
 * detail, its own path, and any other spelling a tab asked by.
 */
/** What a read among a workspace's paths holds: one record, or a ticker's charts (`useSymbolCharts`). */
type PathRead = Artifact | Artifact[] | null;

/** `read` with the record `artifactId` passed through `patch`, wherever in it the record is. */
function patchRead(read: PathRead | undefined, artifactId: string, patch: (a: Artifact) => Artifact): PathRead | undefined {
  if (Array.isArray(read)) {
    return read.some((a) => a.artifact_id === artifactId)
      ? read.map((a) => (a.artifact_id === artifactId ? patch(a) : a))
      : read;
  }
  return read?.artifact_id === artifactId ? patch(read) : read;
}

export function putArtifact(qc: QueryClient, artifact: Artifact): void {
  qc.setQueryData(queryKeys.artifacts.detail(artifact.artifact_id), artifact);
  if (artifact.drive) qc.setQueryData(queryKeys.artifacts.driveLink(artifact.drive.entry_id), artifact);
  if (artifact.workspace_id === null) return;
  qc.setQueryData(queryKeys.artifacts.byTarget(artifact.workspace_id, artifact), artifact);
  qc.setQueriesData<PathRead>(
    { queryKey: queryKeys.artifacts.pathsIn(artifact.workspace_id) },
    (cached) => patchRead(cached, artifact.artifact_id, () => artifact),
  );
}

/** Move the record's counts in every entry that holds it, for a read shown before the server answers. */
function patchArtifactEverywhere(qc: QueryClient, artifactId: string, patch: (a: Artifact) => Artifact): void {
  qc.setQueryData<Artifact>(queryKeys.artifacts.detail(artifactId), (a) => (a ? patch(a) : a));
  qc.setQueriesData<PathRead>(
    { queryKey: queryKeys.artifacts.allByPath },
    (cached) => patchRead(cached, artifactId, patch),
  );
}

/** The record of one artifact, from wherever a view has it: its detail, or a tab's read by path. */
function cachedArtifact(qc: QueryClient, artifactId: string): Artifact | undefined {
  const detail = qc.getQueryData<Artifact>(queryKeys.artifacts.detail(artifactId));
  if (detail) return detail;
  for (const [, data] of qc.getQueriesData<PathRead>({ queryKey: queryKeys.artifacts.allByPath })) {
    const found = Array.isArray(data) ? data.find((a) => a.artifact_id === artifactId) : data;
    if (found?.artifact_id === artifactId) return found;
  }
  return undefined;
}

// --- Records ---

/** The read a tab makes of a target's record. */
function artifactTargetQuery(workspaceId: string, target: ArtifactTarget) {
  return {
    queryKey: queryKeys.artifacts.byTarget(workspaceId, target),
    queryFn: () => findArtifact(workspaceId, target),
    staleTime: 30_000,
    retry: retryUnlessClientError,
  };
}

/** A target as no hook reads one: a hook given none reads nothing. */
const NO_TARGET: ArtifactTarget = { kind: 'file', path: '' };

/**
 * A target's record, or null for one never recorded. Never makes one. The
 * target is as `targetFor` keys it, so two spellings of a file are one entry.
 */
export function useArtifactRecord(
  workspaceId: string | null | undefined,
  target: ArtifactTarget | null,
  { enabled = true }: { enabled?: boolean } = {},
): UseQueryResult<Artifact | null, Error> {
  const keyed = target ?? NO_TARGET;
  return useQuery<Artifact | null, Error>({
    ...artifactTargetQuery(workspaceId ?? '', keyed),
    enabled: enabled && !!workspaceId && !!keyed.path,
  });
}

/** A read that gave up with nothing read earlier to stand in: what would show is not what there is. */
export function readFailed(query: { isError: boolean; data: unknown }): boolean {
  return query.isError && query.data === undefined;
}

/**
 * The records of every timeframe of a ticker's chart in the workspace, for
 * what a chart says of its other timeframes: their counts in the toolbar, and
 * their comments in the list.
 */
export function useSymbolCharts(
  workspaceId: string | null | undefined,
  symbol: string | null,
  { enabled = true }: { enabled?: boolean } = {},
): UseQueryResult<Artifact[], Error> {
  return useQuery<Artifact[], Error>({
    queryKey: queryKeys.artifacts.chartsOf(workspaceId ?? '', symbol ?? ''),
    queryFn: () => listSymbolCharts(workspaceId!, symbol!),
    enabled: enabled && !!workspaceId && !!symbol,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** One record by id; 404 when it is not the caller's. */
export function useArtifact(artifactId: string | null | undefined): UseQueryResult<Artifact, Error> {
  return useQuery<Artifact, Error>({
    queryKey: queryKeys.artifacts.detail(artifactId ?? ''),
    queryFn: () => getArtifact(artifactId!),
    enabled: !!artifactId,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/**
 * Get-or-create, private, as a query so every view of the file and every
 * write that needs the id share one request. The answer is seeded into the
 * reads by path once any still in flight is cancelled: one sent before the
 * record existed would land null over it.
 */
function ensureQuery(qc: QueryClient, workspaceId: string, target: ArtifactTarget) {
  return {
    queryKey: queryKeys.artifacts.ensuredTarget(workspaceId, target),
    queryFn: async (): Promise<Artifact> => {
      const artifact = await ensureArtifact(workspaceId, target);
      const asked = queryKeys.artifacts.byTarget(workspaceId, target);
      const canonical = queryKeys.artifacts.byTarget(workspaceId, artifact);
      await Promise.all([
        qc.cancelQueries({ queryKey: asked, exact: true }),
        qc.cancelQueries({ queryKey: canonical, exact: true }),
      ]);
      putArtifact(qc, artifact);
      qc.setQueryData(asked, artifact);
      return artifact;
    },
    // A record once made stays made; the read by path is what notices one dropped.
    staleTime: Infinity,
    retry: retryUnlessClientError,
  };
}

export interface OwnedArtifact {
  /** Undefined until the record is made or read. */
  record: Artifact | undefined;
  /** The record could not be made, so nothing that names it can start. */
  error: Error | null;
  fetching: boolean;
  retry: () => void;
}

/**
 * The record of a file its owner is looking at, made if it has none. Every
 * view asking for the same file shares the one ensure; the record itself is
 * then read by path, where a publish and the user feed keep it current. A
 * record dropped while a view is open (the file renamed away and written
 * again) is made again, so the view never sits on a file with no record.
 */
export function useOwnedArtifact(
  workspaceId: string | null | undefined,
  target: ArtifactTarget | null,
  { enabled = true }: { enabled?: boolean } = {},
): OwnedArtifact {
  const qc = useQueryClient();
  const keyed = target ?? NO_TARGET;
  const on = enabled && !!workspaceId && !!keyed.path;
  const ensured = useQuery<Artifact, Error>({ ...ensureQuery(qc, workspaceId ?? '', keyed), enabled: on });
  // Read only once ensured: the ensure seeds it, so this view sends no GET of its own.
  const read = useQuery<Artifact | null, Error>({
    ...artifactTargetQuery(workspaceId ?? '', keyed),
    enabled: on && ensured.isSuccess,
  });
  const dropped = on && ensured.isSuccess && read.data === null && read.dataUpdatedAt > ensured.dataUpdatedAt;
  const { refetch } = ensured;
  useEffect(() => {
    if (dropped) void refetch({ cancelRefetch: false });
  }, [dropped, refetch]);
  return {
    record: read.data !== undefined ? read.data ?? undefined : ensured.data,
    error: ensured.error,
    fetching: ensured.isFetching,
    retry: () => void refetch(),
  };
}

/**
 * The comments' record for a view of them (`CommentLayer`). With `ensure` it
 * is made if it has none, as `useOwnedArtifact` makes a file's; without, it is
 * only read, which suits a chart: looked at far more often than commented on.
 * `loaded` once there are no comments still to wait for, and `hashable` while
 * a new comment should carry the live file's hash: a file with comments to
 * compare against or versions published. A chart has no file to hash.
 */
export function useCommentRecord(
  workspaceId: string,
  target: ArtifactTarget,
  { ensure }: { ensure: boolean },
): {
  artifact: Artifact | undefined;
  error: Error | null;
  /** The record or its comments could not be read and nothing read earlier stands in: what shows is not what there is. */
  failed: boolean;
  retry: () => void;
  loaded: boolean;
  hashable: boolean;
} {
  const owned = useOwnedArtifact(workspaceId, target, { enabled: ensure });
  const found = useArtifactRecord(workspaceId, target, { enabled: !ensure });
  const artifact = ensure ? owned.record : (found.data ?? undefined);
  const comments = useArtifactComments(artifact?.artifact_id);
  // A comments read that gave up ends the wait as a failed record read does,
  // so an open asked of the layer settles on what is there instead of waiting.
  const recordError = ensure ? owned.error : found.error;
  const error = recordError ?? comments.error;
  const failed = (recordError !== null && artifact === undefined) || readFailed(comments);
  const retry = () => {
    if (recordError) {
      if (ensure) owned.retry();
      else void found.refetch();
    }
    if (comments.error) void comments.refetch();
  };
  return {
    artifact,
    error,
    failed,
    retry,
    // One that cannot have a record, or that has none yet and is only read, has no comments to wait for.
    loaded: error !== null || (!ensure && found.data === null) || comments.isSuccess,
    hashable: target.kind === 'file' && !!artifact && (artifact.open_comments > 0 || artifact.latest_seq > 0),
  };
}

/**
 * The record for a target, for a write that must name it (a first comment, a
 * bind) from a view that may not have it yet. A record already read is used
 * as it is; otherwise this joins the views' ensure, or starts it.
 */
export function useEnsureArtifact(): (workspaceId: string, target: ArtifactTarget) => Promise<Artifact> {
  const qc = useQueryClient();
  return useCallback(async (workspaceId: string, target: ArtifactTarget) => {
    const known = qc.getQueryData<Artifact | null>(queryKeys.artifacts.byTarget(workspaceId, target));
    return known ?? qc.fetchQuery(ensureQuery(qc, workspaceId, target));
  }, [qc]);
}

// --- Where comments go ---

/**
 * The default destination and the "To:" menu's candidates. `besideThreadId`
 * is the chat beside the panel; null in the standalone view.
 */
export function useArtifactDestinations(
  artifactId: string | null | undefined,
  besideThreadId: string | null,
): UseQueryResult<ArtifactDestinations, Error> {
  return useQuery<ArtifactDestinations, Error>({
    queryKey: queryKeys.artifacts.destinations(artifactId ?? '', besideThreadId),
    queryFn: () => getArtifactDestinations(artifactId!, besideThreadId),
    enabled: !!artifactId,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/**
 * The chats a comment on the record could go to, matching `q`: the "Another
 * chat…" list. The text is the caller's to settle (`useDebouncedValue`), so a
 * read goes out per pause, not per key; the last answer stays up meanwhile.
 */
export function useDestinationThreads(
  artifactId: string | null | undefined,
  q: string,
  { enabled = true }: { enabled?: boolean } = {},
): UseQueryResult<DestinationThread[], Error> {
  return useQuery<DestinationThread[], Error>({
    queryKey: queryKeys.artifacts.destinationThreads(artifactId ?? '', q),
    queryFn: () => listDestinationThreads(artifactId!, q),
    enabled: enabled && !!artifactId,
    staleTime: 30_000,
    placeholderData: (previous) => previous,
    retry: retryUnlessClientError,
  });
}

/**
 * One chat a kept draft named, if comments on the record may still go there
 * (`findDestinationThread`); null where they may not. Read with the "Another
 * chat…" list, so what makes that stale makes this stale too.
 */
export function useDestinationThread(
  artifactId: string | null | undefined,
  threadId: string | null,
): UseQueryResult<DestinationThread | null, Error> {
  return useQuery<DestinationThread | null, Error>({
    queryKey: queryKeys.artifacts.destinationThread(artifactId ?? '', threadId ?? ''),
    queryFn: () => findDestinationThread(artifactId!, threadId!),
    enabled: !!artifactId && !!threadId,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** Bind and unbind. A bind makes the record if the file has none. */
export function useArtifactBinding() {
  const qc = useQueryClient();
  const ensure = useEnsureArtifact();
  const settle = (artifact: Artifact) => {
    putArtifact(qc, artifact);
    void qc.invalidateQueries({ queryKey: queryKeys.artifacts.destinationsOf(artifact.artifact_id) });
  };
  const bind = useMutation({
    mutationFn: async ({ workspaceId, target, threadId }: { workspaceId: string; target: ArtifactTarget; threadId: string }) => {
      const artifact = await ensure(workspaceId, target);
      return bindArtifact(artifact.artifact_id, threadId);
    },
    onSuccess: settle,
  });
  const unbind = useMutation({
    mutationFn: (artifactId: string) => unbindArtifact(artifactId),
    onSuccess: settle,
  });
  return { bind, unbind };
}

// --- Publish and versions ---

/**
 * The link of a Drive file the reader is about to share, made private if it
 * has none. Read again on every open: in a shared space another member may
 * have published, changed or stopped it since.
 */
export function useDriveLink(space: string, entryId: string): OwnedArtifact {
  const link = useQuery<Artifact, Error>({
    queryKey: queryKeys.artifacts.driveLink(entryId),
    queryFn: () => ensureDriveLink(space, entryId),
    staleTime: 0,
    refetchOnMount: 'always',
    retry: retryUnlessClientError,
  });
  return { record: link.data, error: link.data ? null : link.error, fetching: link.isFetching, retry: () => void link.refetch() };
}

/**
 * The live file against the latest version, and what a publish now would
 * carry. It reads the computer, so a view asks only while it shows it: the
 * crumb of a published file, and the Publish dialog (`always` re-reads on
 * open, as the review step must describe the files as they are now). Only the
 * review sends the page's report of what it loaded (`report`): a page that
 * keeps loading files would otherwise make every view read again each time.
 */
export function useArtifactStatus(
  artifact: Artifact | null | undefined,
  { enabled = true, always = false, report = false }: { enabled?: boolean; always?: boolean; report?: boolean } = {},
): UseQueryResult<ArtifactStatus, Error> {
  const artifactId = artifact?.artifact_id ?? '';
  const reported = usePageLoads(artifact?.workspace_id ?? '', artifact?.path ?? '');
  const loads = report ? reported : NO_PAGE_LOADS;
  return useQuery<ArtifactStatus, Error>({
    queryKey: queryKeys.artifacts.statusWith(artifactId, loads.now, loads.earlier),
    queryFn: () => getArtifactStatus(artifactId, loads),
    // A new report reads the list again, which stays on screen meanwhile. Never
    // another file's: a view stays mounted from tab to tab, and the placeholder
    // reaches a disabled query too.
    placeholderData: (previous, query) =>
      (query && partialMatchKey(query.queryKey, queryKeys.artifacts.status(artifactId)) ? previous : undefined),
    enabled: enabled && !!artifactId,
    staleTime: always ? 0 : 30_000,
    refetchOnMount: always ? 'always' : true,
    // Each read copies the file's whole list off the computer. A change
    // arrives as an event; only the dialog reviewing it reads again on focus.
    refetchOnWindowFocus: always,
    retry: retryUnlessClientError,
  });
}

/**
 * One file taken off what a publish carries, or put back. Pending until the
 * list has been read again, so a box shows what the owner asked for until the
 * list says the same.
 */
export function useFileLeftOut(artifactId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationKey: queryKeys.artifacts.leftOut(artifactId),
    mutationFn: ({ path, leftOut }: { path: string; leftOut: boolean }) =>
      setArtifactFileLeftOut(artifactId, path, leftOut),
    onSuccess: async (artifact: Artifact) => {
      putArtifact(qc, artifact);
      await qc.invalidateQueries({ queryKey: queryKeys.artifacts.status(artifactId) });
    },
  });
}

/** A file is being taken off the list or put back, so the list may not be what a publish would find. */
export function useFileLeftOutPending(artifactId: string): boolean {
  return useIsMutating({ mutationKey: queryKeys.artifacts.leftOut(artifactId) }) > 0;
}

/** Newest first. */
export function useArtifactVersions(
  artifactId: string | null | undefined,
  { enabled = true }: { enabled?: boolean } = {},
): UseQueryResult<ArtifactVersion[], Error> {
  return useQuery<ArtifactVersion[], Error>({
    queryKey: queryKeys.artifacts.versions(artifactId ?? ''),
    queryFn: () => listArtifactVersions(artifactId!),
    enabled: enabled && !!artifactId,
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/**
 * Where the owner frames a published version from, renewed before it lapses.
 * Renewal only matters to the next load: a frame already showing a version
 * keeps the document it has.
 */
export function useArtifactGrant(artifactId: string | null | undefined): UseQueryResult<ArtifactGrant, Error> {
  return useQuery<ArtifactGrant, Error>({
    queryKey: queryKeys.artifacts.grant(artifactId ?? ''),
    queryFn: () => createArtifactGrant(artifactId!),
    enabled: !!artifactId,
    staleTime: ({ state }) =>
      msUntilRenewal(state.data?.expires_in, state.dataUpdatedAt, GRANT_RENEW_MARGIN_MS, state.dataUpdatedAt),
    refetchInterval: ({ state }) =>
      isClientError(state.error)
        ? false
        : Math.max(msUntilRenewal(state.data?.expires_in, state.dataUpdatedAt, GRANT_RENEW_MARGIN_MS), MIN_RENEW_INTERVAL_MS),
    gcTime: GRANT_GC_MS,
    retry: retryUnlessClientError,
  });
}

/**
 * Publish (and Update), unshare and keep updated, on a record the view
 * already holds (`useOwnedArtifact`). Each answers with the record, which
 * replaces every cached copy; versions and status are read again, and the
 * workspace's share links, which list what is shared.
 */
export function useArtifactPublishing() {
  const qc = useQueryClient();
  const settle = (artifact: Artifact) => {
    putArtifact(qc, artifact);
    refreshArtifactRecord(qc, { artifactId: artifact.artifact_id, workspaceId: artifact.workspace_id, kind: artifact.kind });
  };
  const publish = useMutation({
    mutationFn: ({ artifactId, body }: { artifactId: string; body: PublishArtifactRequest }) =>
      publishArtifact(artifactId, body),
    onSuccess: ({ artifact }) => settle(artifact),
    // A list that changed under the review is read again for the next look.
    onError: (_err, { artifactId }) => {
      void qc.invalidateQueries({ queryKey: queryKeys.artifacts.status(artifactId) });
    },
  });
  const unshare = useMutation({
    mutationFn: (artifactId: string) => unshareArtifact(artifactId),
    onSuccess: settle,
  });
  const keepUpdated = useMutation({
    mutationFn: ({ artifact, on }: { artifact: Artifact; on: boolean }) =>
      setArtifactKeepUpdated(artifact.artifact_id, on, linkShown(artifact)),
    onSuccess: settle,
  });
  const audience = useMutation({
    mutationFn: ({ artifact, to }: { artifact: Artifact; to: AudienceChoice }) =>
      setArtifactAudience(artifact.artifact_id, to, linkShown(artifact)),
    onSuccess: settle,
  });
  return { publish, unshare, keepUpdated, audience };
}

// --- Comments ---

/**
 * Every comment on the file, by pin number. Each write invalidates it, and
 * so does an `artifact_comment` event, which is how an agent's answer or
 * another tab's edit arrives.
 */
export function useArtifactComments(artifactId: string | null | undefined): UseQueryResult<ArtifactComment[], Error> {
  return useQuery<ArtifactComment[], Error>({ ...artifactCommentsQuery(artifactId ?? ''), enabled: !!artifactId });
}

/** The read of a record's comments, for a view that reads several records' at once. */
export function artifactCommentsQuery(artifactId: string) {
  return {
    queryKey: queryKeys.artifacts.comments(artifactId),
    queryFn: () => listArtifactComments(artifactId),
    staleTime: 30_000,
    retry: retryUnlessClientError,
  };
}

/** The file's comments as the server has them now, into the same cache entry the cards read. */
export function fetchArtifactComments(queryClient: QueryClient, artifactId: string): Promise<ArtifactComment[]> {
  return queryClient.fetchQuery<ArtifactComment[], Error>({
    queryKey: queryKeys.artifacts.comments(artifactId),
    queryFn: () => listArtifactComments(artifactId),
    staleTime: 0,
  });
}

/** What a thread's next send carries: the comments queued for it, on any file. */
export function useQueuedArtifactComments(threadId: string | null | undefined): UseQueryResult<QueuedArtifactComment[], Error> {
  return useQuery<QueuedArtifactComment[], Error>({
    queryKey: queryKeys.artifacts.queued(threadId ?? ''),
    queryFn: () => listQueuedArtifactComments(threadId!),
    enabled: !!threadId && threadId !== '__default__',
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

/** What a read moved, to put back if the server refuses it. */
interface ReadSnapshot {
  comments: ArtifactComment[] | undefined;
  artifact: Artifact | undefined;
}

/**
 * Move the file's cached comments by `move` at once, and the record's count
 * (of comments with something unread) by how many the move cleared, or to
 * `unreadAfter` when the read covers the whole file.
 */
async function moveReads(
  qc: QueryClient,
  artifactId: string,
  move: (comments: ArtifactComment[]) => ArtifactComment[],
  unreadAfter?: number,
): Promise<ReadSnapshot> {
  const commentsKey = queryKeys.artifacts.comments(artifactId);
  await qc.cancelQueries({ queryKey: commentsKey });
  const comments = qc.getQueryData<ArtifactComment[]>(commentsKey);
  const artifact = cachedArtifact(qc, artifactId);
  let lost = 0;
  if (comments) {
    const next = move(comments);
    lost = unreadComments(comments) - unreadComments(next);
    qc.setQueryData<ArtifactComment[]>(commentsKey, next);
  }
  if (artifact) {
    const unread = unreadAfter ?? Math.max(0, artifact.unread - lost);
    if (unread !== artifact.unread) patchArtifactEverywhere(qc, artifactId, (a) => ({ ...a, unread }));
  }
  return { comments, artifact };
}

function restoreReads(qc: QueryClient, artifactId: string, snapshot: ReadSnapshot | undefined): void {
  if (snapshot?.comments) qc.setQueryData(queryKeys.artifacts.comments(artifactId), snapshot.comments);
  const was = snapshot?.artifact;
  if (was) patchArtifactEverywhere(qc, artifactId, (a) => ({ ...a, unread: was.unread }));
}

/**
 * Read again what a read changed: the comments, the record's count wherever a
 * tab holds it (no workspace is known here), and every queue, whose rows
 * carry the counts too.
 */
function refreshReads(qc: QueryClient, artifactId: string): void {
  refreshArtifactComments(qc, [{ artifactId }], ALL);
}

/**
 * The owner has read a comment up to `through`, the `seq` of the newest
 * message the view displayed. Shown at once and put back if refused; the
 * server tells the owner's other tabs, so their counts clear too.
 */
export function useMarkArtifactCommentRead(artifactId: string | null | undefined) {
  const qc = useQueryClient();
  const id = artifactId ?? '';
  return useMutation({
    mutationFn: ({ commentId, through }: { commentId: string; through: number }) =>
      markArtifactCommentRead(id, commentId, through),
    onMutate: ({ commentId, through }) =>
      moveReads(qc, id, (comments) => comments.map((c) => (c.comment_id === commentId ? readThrough(c, through) : c))),
    onSuccess: (comment) => {
      qc.setQueryData<ArtifactComment[]>(queryKeys.artifacts.comments(id), (prev) =>
        prev?.map((c) => (c.comment_id === comment.comment_id ? comment : c)),
      );
    },
    onError: (_err, _vars, snapshot) => restoreReads(qc, id, snapshot),
    onSettled: () => refreshReads(qc, id),
  });
}

/**
 * The owner has read every comment on the records, each up to its latest
 * message: a chart's on screen and its ticker's other timeframes, which its
 * badge counts together.
 */
export function useMarkArtifactCommentsRead() {
  const qc = useQueryClient();
  return useMutation({
    // Each record stands on its own: one refused puts back only its own count.
    mutationFn: (ids: string[]) => Promise.allSettled(ids.map(markArtifactCommentsRead)),
    onMutate: (ids) => Promise.all(ids.map((id) => moveReads(qc, id, (comments) => readAll(comments), 0))),
    onSuccess: (results, ids, snapshots) => {
      results.forEach((result, i) => {
        if (result.status === 'fulfilled') qc.setQueryData<ArtifactComment[]>(queryKeys.artifacts.comments(ids[i]), result.value);
        else restoreReads(qc, ids[i], snapshots?.[i]);
      });
    },
    onSettled: (_data, _err, ids) => ids.forEach((id) => refreshReads(qc, id)),
  });
}

/**
 * A file's unread, from its comments: the comments holding an unread agent
 * message, in pin order so a view can open the first, and how many. Where
 * the comments are not loaded, the record's own `unread` is the same count.
 */
export function useArtifactUnread(artifactId: string | null | undefined): ArtifactUnread {
  const { data } = useArtifactComments(artifactId);
  return useMemo(() => artifactUnread(data ?? []), [data]);
}
