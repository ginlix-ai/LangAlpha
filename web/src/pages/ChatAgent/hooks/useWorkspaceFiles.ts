import { useCallback, useMemo, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '../../../lib/queryKeys';
import { listWorkspaceFiles, type ReadFrom } from '../utils/api';
import { apiErrorDetail, apiErrorStatus } from '@/api/errors';
import { awayRefetch, backupCode, unreachableCode } from '../utils/computerAway';

interface UseWorkspaceFilesOptions {
  includeSystem?: boolean;
}

/**
 * Where the files listed came from, as the server says: the computer, or its
 * backup (`unreachable` the connect code of a computer that is away, null for
 * a stopped one's), or nowhere, the computer away with no backup to stand in
 * (`failed`, its code from the 503).
 */
export type FilesSource = ReadFrom | { kind: 'failed'; unreachable: string };

interface UseWorkspaceFilesResult {
  files: string[];
  /** The folder holds more files than the listing brought back. */
  truncated: boolean;
  loading: boolean;
  error: string | null;
  /** Null while nothing is listed and the computer did not refuse. */
  source: FilesSource | null;
  /** For a user's action: starts a stopped computer to list it live. */
  refresh: () => Promise<void>;
  /**
   * For a refresh nobody asked for, such as after the agent writes: a stopped
   * computer answers from its stored copy instead of being started.
   */
  refreshInBackground: () => Promise<void>;
}

interface RefreshSlot {
  again: boolean;
  autoStart: boolean;
  done: Promise<void>;
}

// Stable fallback — a fresh [] per render would churn the identity of every
// consumer's `files` prop while the query has no data yet.
const NO_FILES: string[] = [];

function filesErrorText(error: unknown, t: TFunction): string {
  const status = apiErrorStatus(error);
  if (status === 503) return t('filePanel:listUnavailable');
  // An owner's SSH machine that answered and refused: asking again gets the
  // same answer, and the server's sentence says what to fix on the machine.
  const detail = apiErrorDetail(error);
  if (status === 422 && typeof detail === 'string' && detail) return detail;
  return t('filePanel:listFailed');
}

function sourceOf(from: ReadFrom | undefined, error: unknown): FilesSource | null {
  if (error) {
    const refused = unreachableCode(error);
    return refused ? { kind: 'failed', unreachable: refused } : null;
  }
  return from ?? null;
}

export function useWorkspaceFiles(
  workspaceId: string | null,
  { includeSystem = false }: UseWorkspaceFilesOptions = {},
): UseWorkspaceFilesResult {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const opts = useMemo(() => ({ includeSystem }), [includeSystem]);

  const { data, isLoading, error } = useQuery({
    queryKey: queryKeys.workspaceFiles.byWs(workspaceId!, opts),
    queryFn: () => listWorkspaceFiles(workspaceId!, '.', { autoStart: false, includeSystem }),
    enabled: !!workspaceId,
    retry: (count, err: { response?: { status?: number } }) =>
      count < 3 && [500, 503].includes(err?.response?.status ?? 0),
    retryDelay: (attempt: number) => (attempt + 1) * 1000,
    staleTime: 30_000,
    // A computer that went away comes back by itself, so its listing is asked
    // for again until it answers live. Never by `refresh`, which would start
    // a stopped one. A backup still on screen keeps it asking past a failed
    // poll, as an open file does.
    refetchInterval: (q) => awayRefetch(q, unreachableCode(q.state.error) ?? backupCode(q.state.data?.from)),
  });

  const source = useMemo(() => sourceOf(data?.from, error), [data?.from, error]);

  // File pings arrive in bursts (attaching to a live subagent replays one per
  // write in a single tick), so a refresh asked for mid-fetch joins one
  // trailing fetch instead of starting its own; that fetch begins after the
  // last request, so it still sees the last write.
  const inFlight = useRef(new Map<string, RefreshSlot>());

  // A user's refresh joining a background one in flight makes the trailing
  // fetch a starting one, so the click is not answered without the computer.
  const runRefresh = useCallback((autoStart: boolean): Promise<void> => {
    if (!workspaceId) return Promise.resolve();
    const key = JSON.stringify([workspaceId, includeSystem]);
    const running = inFlight.current.get(key);
    if (running) {
      running.again = true;
      running.autoStart ||= autoStart;
      return running.done;
    }
    const slot: RefreshSlot = { again: false, autoStart, done: Promise.resolve() };
    inFlight.current.set(key, slot);
    slot.done = (async () => {
      try {
        do {
          slot.again = false;
          try {
            const data = await listWorkspaceFiles(workspaceId, '.', { autoStart: slot.autoStart, includeSystem });
            queryClient.setQueryData(queryKeys.workspaceFiles.byWs(workspaceId, { includeSystem }), data);
          } catch {
            // Awaited so the refetch this starts cannot land after, and
            // overwrite, the trailing fetch's newer list.
            await queryClient.invalidateQueries({ queryKey: queryKeys.workspaceFiles.byWs(workspaceId, { includeSystem }) });
          }
        } while (slot.again);
      } finally {
        inFlight.current.delete(key);
      }
    })();
    return slot.done;
  }, [queryClient, workspaceId, includeSystem]);
  const refresh = useCallback(() => runRefresh(true), [runRefresh]);
  const refreshInBackground = useCallback(() => runRefresh(false), [runRefresh]);

  return {
    files: data?.files || NO_FILES,
    truncated: data?.truncated === true,
    loading: isLoading,
    error: error ? filesErrorText(error, t) : null,
    source,
    refresh,
    refreshInBackground,
  };
}
