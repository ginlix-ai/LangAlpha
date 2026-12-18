/**
 * The workspace page's group chats, every one a page at a time. Its own
 * module and cache entry (`queryKeys.threads.groupChatPages`), apart from the
 * sidebar's first page in `useGroupChats`, so the infinite query stays out of
 * the first-load bundle: only the lazy workspace page imports this.
 */
import { useMemo } from 'react';
import { infiniteQueryOptions, useInfiniteQuery } from '@tanstack/react-query';
import { listGroupChats } from '@/api/groupChats';
import { retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import type { GroupChat, GroupChatsResponse } from '@/types/groupChats';
import { GROUP_CHATS_LIMIT, useGroupChatAccess } from './useGroupChats';

function groupChatPagesQuery(workspaceId: string, archived: boolean) {
  return infiniteQueryOptions({
    queryKey: queryKeys.threads.groupChatPages(workspaceId, archived),
    queryFn: ({ pageParam, signal }) =>
      listGroupChats(workspaceId, { limit: GROUP_CHATS_LIMIT, offset: pageParam, archived, signal }),
    initialPageParam: 0,
    // Offset paging, as the gallery's: the next page starts where the loaded
    // rows end, which an archived or deleted row has already left.
    getNextPageParam: (lastPage: GroupChatsResponse, allPages: GroupChatsResponse[]) => {
      const loaded = allPages.reduce((n, page) => n + page.threads.length, 0);
      return loaded < (lastPage.total ?? 0) ? loaded : undefined;
    },
    staleTime: 30_000,
    retry: retryUnlessClientError,
  });
}

const NO_CHATS: GroupChat[] = [];

/** The pages' rows, each chat once. A new message puts its chat first, so
 *  between two page reads the rows below it move down one and the next page
 *  can begin with the row the last one ended on. */
function chatsOf(pages: readonly GroupChatsResponse[] | undefined): GroupChat[] {
  if (!pages?.length) return NO_CHATS;
  if (pages.length === 1) return pages[0].threads;
  const seen = new Set<string>();
  return pages.flatMap((page) => page.threads).filter((chat) => {
    if (seen.has(chat.thread_id)) return false;
    seen.add(chat.thread_id);
    return true;
  });
}

/** The workspace's group chats read so far, newest activity first; the
 *  archived ones with `archived`. `loadMore` reads the next page while
 *  `hasMore`. Asks nothing where `useGroupChats` would ask nothing. */
export function useGroupChatPages(workspaceId: string | null | undefined, { archived = false, enabled = true } = {}) {
  const { read } = useGroupChatAccess(workspaceId);
  const query = useInfiniteQuery({ ...groupChatPagesQuery(workspaceId ?? '', archived), enabled: read && enabled && !!workspaceId });
  const pages = query.data?.pages;
  const chats = useMemo(() => chatsOf(pages), [pages]);
  const { fetchNextPage } = query;
  return {
    chats,
    // Every page echoes the server's count, and the row patches keep each in
    // step, so the newest page's is current.
    total: pages?.at(-1)?.total ?? chats.length,
    isPending: read && enabled && query.isPending,
    isError: query.isError,
    hasMore: query.hasNextPage,
    loadingMore: query.isFetchingNextPage,
    loadMore: () => void fetchNextPage(),
  };
}
