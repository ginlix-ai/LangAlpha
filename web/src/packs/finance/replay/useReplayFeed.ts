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
}

/**
 * The feed a chart tab replays, from the pack source its ask names, read in
 * the workspace the tab is about. A feed is a finished record, so it is read
 * once per (workspace, source, ref) and kept. Nothing is asked until the
 * server has said which packs it runs; a source no offered pack serves, a ref
 * it has no feed for and a malformed feed fail at once, without a retry, and
 * a feed already read from a source that is no longer offered is not shown.
 * Its symbols are checked in the chart's spelling (`displaySpelling`), so a
 * feed naming one instrument twice (`700.HK` and `0700.HK`) is malformed.
 */
export function useReplayFeed(ask: TabFeedAsk | undefined, workspaceId: string | undefined): ReplayFeedState | null {
  const offered = useSettledServerPacks();
  const queryKey = ask ? queryKeys.chartReplay.feed(workspaceId ?? null, ask.source, ask.ref) : queryKeys.chartReplay.all;
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => loadReplayFeed(ask!, { offered, workspaceId, signal }),
    enabled: !!ask && offered !== undefined,
    staleTime: Infinity,
    retry: (count, error) => replayFeedRetryable(error) && count < 1,
  });
  if (!ask) return null;
  const account = hashKey(queryKey);
  if (offered === undefined) return { account, status: 'loading', feed: null };
  if (!tabSource(CHART_TAB, ask.source, offered)) return { account, status: 'error', feed: null, error: null };
  if (query.data) return { account, status: 'ready', feed: query.data };
  if (!query.isError) return { account, status: 'loading', feed: null };
  return { account, status: 'error', feed: null, error: query.error instanceof TabFeedNotFound ? query.error.words ?? null : null };
}
