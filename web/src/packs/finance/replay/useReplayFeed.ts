import { hashKey, useQuery } from '@tanstack/react-query';
import { useSettledServerPacks } from '@/hooks/useServerPacks';
import { queryKeys } from '@/lib/queryKeys';
import { TabFeedNotFound, tabSource, type TabFeedAsk } from '@/lib/tabSources';
import { CHART_TAB } from '../chat/chartTabName';
import { loadReplayFeed, replayFeedRetryable, type ReplayFeed } from './replayFeed';

export interface ReplayFeedState {
  /** What the feed is of: its (workspace, source, ref), as one string. */
  account: string;
  status: 'loading' | 'ready' | 'error';
  feed: ReplayFeed | null;
  /** With `error`, the source's own words, from a feed it does not have (`TabFeedNotFound`); null for any other failure. */
  error?: string | null;
  /** With `error`, asks again; absent where another ask would only fail the same way (`replayFeedRetryable`). */
  retry?(): void;
  /** With `ready`, when the feed was last read, in ms: a feed still going on read again unchanged is the same object, read later. */
  updatedAt?: number;
  /** With `ready`, a feed still going on could not be read again last time: `feed` is the one before. */
  stale?: boolean;
}

/**
 * The feed a chart tab replays, from the pack source its ask names, read in
 * the workspace the tab is about. A finished record is read once per
 * (workspace, source, ref) and kept; one still going on (`open`) is asked
 * again every `open.refresh` seconds while the page is in front, or on coming
 * back to it after longer, and a failed ask keeps the feed it had, `stale`
 * until one is answered. An unchanged answer keeps the feed's object, so
 * nothing starts over; `updatedAt` says it was read again. Nothing is asked
 * until the server has said which packs it runs; a source no offered pack
 * serves, a ref it has no feed for and a malformed feed fail at once, without
 * a retry, and a feed already read from a source that is no longer offered is
 * not shown. Its symbols are checked in the chart's spelling
 * (`displaySpelling`), so a feed naming one instrument twice (`700.HK` and
 * `0700.HK`) is malformed.
 */
export function useReplayFeed(ask: TabFeedAsk | undefined, workspaceId: string | undefined): ReplayFeedState | null {
  const offered = useSettledServerPacks();
  const queryKey = ask ? queryKeys.chartReplay.feed(workspaceId ?? null, ask.source, ask.ref) : queryKeys.chartReplay.all;
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => loadReplayFeed(ask!, { offered, workspaceId, signal }),
    enabled: !!ask && offered !== undefined,
    // Its interval skips a page behind others, so coming back asks at once for one whose time has passed.
    staleTime: (q) => (q.state.data?.open ? q.state.data.open.refresh * 1000 : Infinity),
    refetchOnWindowFocus: true,
    refetchInterval: (q) => (q.state.data?.open ? q.state.data.open.refresh * 1000 : false),
    retry: (count, error) => replayFeedRetryable(error) && count < 1,
  });
  if (!ask) return null;
  const account = hashKey(queryKey);
  if (offered === undefined) return { account, status: 'loading', feed: null };
  if (!tabSource(CHART_TAB, ask.source, offered)) return { account, status: 'error', feed: null, error: null };
  if (query.data) return { account, status: 'ready', feed: query.data, updatedAt: query.dataUpdatedAt, stale: query.isError && !!query.data.open };
  if (!query.isError) return { account, status: 'loading', feed: null };
  return {
    account, status: 'error', feed: null,
    error: query.error instanceof TabFeedNotFound ? query.error.words ?? null : null,
    ...(replayFeedRetryable(query.error) && { retry: query.refetch }),
  };
}
