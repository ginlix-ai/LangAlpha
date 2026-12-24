import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { listOpenCalls } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import { botsAtWork, type OpenCalls } from '@/lib/threadPostCalls';
import type { ThreadPostCall } from '@/types/bots';

/** Between reads while a bot is at work. */
const ASK_MS = 4000;

export interface PlaceCalls {
  /** The bots at work on an answer in this place. */
  here: readonly ThreadPostCall[];
  /** The bots at work on an answer in a message's comments. */
  under: (postId: string) => readonly ThreadPostCall[];
  /** The calls still open, by post; null while unknown. */
  open: ReadonlySet<string> | null;
}

const NONE: readonly ThreadPostCall[] = [];

/** The bots at work in a chat, as one place of it shows them: the chat
 *  itself, or a message's comments (`parentId`). */
export function useOpenCalls(threadId: string, parentId: string | null): PlaceCalls {
  const { data } = useQuery({
    queryKey: queryKeys.threadPosts.calls(threadId),
    queryFn: async ({ signal }): Promise<OpenCalls> => ({ calls: await listOpenCalls(threadId, signal) }),
    refetchInterval: ({ state }) => (state.data?.calls.length || state.data?.askAgain ? ASK_MS : false),
    retry: retryUnlessClientError,
  });
  return useMemo(() => {
    if (!data) return { here: NONE, under: () => NONE, open: null };
    const byPlace = new Map<string | null, ThreadPostCall[]>();
    for (const call of data.calls) byPlace.set(call.answered_in, [...(byPlace.get(call.answered_in) ?? []), call]);
    const atWork = new Map([...byPlace].map(([place, calls]) => [place, botsAtWork(calls)]));
    return {
      here: atWork.get(parentId) ?? NONE,
      under: (postId) => atWork.get(postId) ?? NONE,
      open: new Set(data.calls.map((c) => c.post_id)),
    };
  }, [data, parentId]);
}
