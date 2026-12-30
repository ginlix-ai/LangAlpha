/**
 * Thread queries read from more than one surface, each defined once so every
 * reader of a key fetches it the same way and agrees on how fresh it is.
 */
import { queryOptions, useQuery } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { isLastingRefusal } from '@/api/errors';
import type { ThreadsResponse } from '@/types/api';
import { fetchAutomationsSavedFrom, getRecentThreads, getThread, getThreadForkCount, getThreadShareStatus, getWorkspaceThreads } from './api';

/**
 * One thread, read to learn its workspace on a direct link. No retry: the chat
 * route shows its access-denied state from this query's error, which a retry
 * would hold back.
 */
export function threadDetailQuery(threadId: string) {
  return queryOptions({
    queryKey: queryKeys.threads.detail(threadId),
    queryFn: () => getThread(threadId),
    retry: false,
  });
}

/**
 * The record of the thread a view shows. `__default__` stands for a thread not
 * yet created, which has none to read, so it reads as no record.
 */
export function useLiveThread(threadId: string | null | undefined) {
  return useSettledThread(threadId) ?? undefined;
}

/**
 * As `useLiveThread`, for a reader that must tell a thread still being read
 * (undefined) from none to read or one that cannot be (null).
 */
export function useSettledThread(threadId: string | null | undefined) {
  const liveId = threadId && threadId !== '__default__' ? threadId : null;
  const { data, isError } = useQuery({ ...threadDetailQuery(liveId ?? ''), enabled: !!liveId });
  if (!liveId) return null;
  return data ?? (isError ? null : undefined);
}

/**
 * How many forks borrow the thread's history, which they stop showing once it
 * is deleted. Read fresh each time its delete dialog opens, and a read that
 * fails says nothing, so it is not retried.
 */
export function threadForkCountQuery(threadId: string) {
  return queryOptions({
    queryKey: queryKeys.threads.forkCount(threadId),
    queryFn: () => getThreadForkCount(threadId),
    staleTime: 0,
    gcTime: 0,
    retry: false,
  });
}

/**
 * A workspace's newest `limit` threads, the list the sidebar and dashboard
 * read. `hideBotWork` leaves out the person's bots' handed-off threads, as
 * the sidebar lists them when they show under their bot alone.
 */
export function workspaceThreadsQuery(workspaceId: string, limit: number, hideBotWork = false) {
  return queryOptions({
    queryKey: queryKeys.threads.page(workspaceId, limit, hideBotWork),
    queryFn: () => getWorkspaceThreads(workspaceId, limit, 0, null, false, hideBotWork) as Promise<ThreadsResponse>,
    staleTime: 30_000,
  });
}

/** The user's newest `limit` threads across every workspace. */
export function recentThreadsQuery(limit: number) {
  return queryOptions({
    queryKey: queryKeys.threads.recent(limit),
    queryFn: () => getRecentThreads(limit, 0) as Promise<ThreadsResponse>,
    staleTime: 30_000,
  });
}

/**
 * A thread's public-link status. Fresh for 30s, so each view's header reads it
 * once; a share panel reads it again as it opens.
 */
export function threadShareQuery(threadId: string) {
  return queryOptions({
    queryKey: queryKeys.threads.share(threadId),
    queryFn: () => getThreadShareStatus(threadId),
    staleTime: 30_000,
    // A refusal stands: asking again only doubles the request.
    retry: (count, error) => count < 1 && !isLastingRefusal(error),
  });
}

/**
 * The automations saved from a thread, which report to it. Under the
 * automations' list prefix, so an edit on the Automations page rereads it.
 */
export function automationsSavedFromQuery(threadId: string) {
  return queryOptions({
    queryKey: queryKeys.automations.list({ savedFromThreadId: threadId }),
    queryFn: () => fetchAutomationsSavedFrom(threadId),
    staleTime: 30_000,
  });
}
