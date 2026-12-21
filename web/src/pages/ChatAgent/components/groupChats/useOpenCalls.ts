import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { listOpenCalls } from '@/api/threadPosts';
import { retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import { botsAtWork, callKey, isOpenCall, type OpenCalls } from '@/lib/threadPostCalls';
import type { ThreadPostCall } from '@/types/bots';

/** Between reads while a bot is at work. */
const ASK_MS = 4000;

export interface PlaceCalls {
  /** The bots at work on an answer in this place. */
  here: readonly ThreadPostCall[];
  /** The bots at work on an answer in a message's comments. */
  under: (postId: string) => readonly ThreadPostCall[];
  /** The calls still open, one per bot a post called (`callKey`); null while unknown. */
  open: ReadonlySet<string> | null;
  /** The viewer's own calls whose turns were refused, by `callKey`: over,
   *  each said under its message with the server's reason. */
  refused: ReadonlyMap<string, ThreadPostCall>;
}

const NONE: readonly ThreadPostCall[] = [];
const NO_REFUSALS: ReadonlyMap<string, ThreadPostCall> = new Map();

/** Open calls are read again while any is open; a refused one is over. */
const anyOpen = (data: OpenCalls | undefined): boolean => !!data?.calls.some(isOpenCall);

/** The bots at work in a chat, as one place of it shows them: the chat
 *  itself, or a message's comments (`parentId`). */
export function useOpenCalls(threadId: string, parentId: string | null): PlaceCalls {
  const { data } = useQuery({
    queryKey: queryKeys.threadPosts.calls(threadId),
    queryFn: async ({ signal }): Promise<OpenCalls> => ({ calls: await listOpenCalls(threadId, signal) }),
    refetchInterval: ({ state }) => (anyOpen(state.data) || state.data?.askAgain ? ASK_MS : false),
    retry: retryUnlessClientError,
  });
  return useMemo(() => {
    if (!data) return { here: NONE, under: () => NONE, open: null, refused: NO_REFUSALS };
    const open = data.calls.filter(isOpenCall);
    const refused = data.calls.filter((c) => !isOpenCall(c));
    const byPlace = new Map<string | null, ThreadPostCall[]>();
    for (const call of open) byPlace.set(call.answered_in, [...(byPlace.get(call.answered_in) ?? []), call]);
    const atWork = new Map([...byPlace].map(([place, calls]) => [place, botsAtWork(calls)]));
    return {
      here: atWork.get(parentId) ?? NONE,
      under: (postId) => atWork.get(postId) ?? NONE,
      open: new Set(open.map((c) => callKey(c.post_id, c.bot.bot_id))),
      refused: refused.length ? new Map(refused.map((c) => [callKey(c.post_id, c.bot.bot_id), c])) : NO_REFUSALS,
    };
  }, [data, parentId]);
}
