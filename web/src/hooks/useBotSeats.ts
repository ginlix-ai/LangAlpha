/**
 * Bots in shared workspaces: which ones a workspace or one of its chats
 * holds, where each of the person's own bots is, and moving one in or out.
 * A bot is in a whole workspace or in single chats of it, and counts only
 * while the workspace lets members bring their bots. Nothing here asks the
 * server while the deployment has `bots_in_shared_workspaces` off, since its
 * routes answer 404 then.
 */
import { useMemo } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { listSeatedBots, seatBot, unseatBot } from '@/api/bots';
import { retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import { botPlace, seatIn, seatsWithout, type BotPlace } from '@/lib/botSeats';
import type { Bot, BotSeat, SeatedBot } from '@/types/bots';
import type { FeatureState } from '@/types/api';
import { useBots } from './useBots';
import { isFeatureEnabled, isFeatureOffered, useFeatures } from './useFeatures';
import { useSharedEntry, useSharedWorkspacesEnabled } from './useSharedWorkspaces';

export const BOTS_IN_SHARED_FEATURE = 'bots_in_shared_workspaces';

/** What the person may do with bots in shared workspaces, as the server
 *  rules it. `read`: the deployment has the feature on and the person is in
 *  shared workspaces, so the posts and the seated bots of those they reach
 *  draw, whether or not they have bots of their own. `act`: the feature is
 *  on for them, which needs their own `bots`, so they may seat their bots
 *  and call one. `act` never holds without `read`. */
export interface BotsInSharedAccess {
  read: boolean;
  act: boolean;
}

export function botsInSharedAccess(features: FeatureState[] | undefined, sharedOn: boolean): BotsInSharedAccess {
  const read = sharedOn && isFeatureOffered(features, BOTS_IN_SHARED_FEATURE);
  return { read, act: read && isFeatureEnabled(features, BOTS_IN_SHARED_FEATURE) };
}

/** {@link botsInSharedAccess} for this person; both off while the flags
 *  load. An account outside an organization reaches no shared workspace. */
export function useBotsInSharedAccess(): BotsInSharedAccess {
  const features = useFeatures().data;
  return botsInSharedAccess(features, useSharedWorkspacesEnabled());
}

/** The bots in a shared workspace for any member who may read them, or with
 *  `threadId` only those that can be called in that chat, while `enabled`. */
export function useSeatedBots(
  workspaceId: string | null | undefined,
  { threadId, enabled = true }: { threadId?: string | null; enabled?: boolean } = {},
) {
  const on = useBotsInSharedAccess().read;
  return useQuery({
    queryKey: threadId
      ? queryKeys.sharedWorkspaces.botsIn(workspaceId ?? '', threadId)
      : queryKeys.sharedWorkspaces.bots(workspaceId ?? ''),
    queryFn: ({ signal }) => listSeatedBots(workspaceId!, { threadId, signal }),
    enabled: on && enabled && !!workspaceId,
    staleTime: 30_000,
    refetchOnWindowFocus: true,
    retry: retryUnlessClientError,
  });
}

/** A move of one of the person's bots: into the whole workspace, into one
 *  chat (`threadId` required), or out (of that chat with `threadId`, else of
 *  the workspace and every chat in it). */
export type PlaceBot = { botId: string; workspaceId: string } & (
  | { place: 'workspace' }
  | { place: 'chat'; threadId: string }
  | { place: 'out'; threadId?: string | null }
);

/** The chat a move names, if any. */
const chatOf = (move: PlaceBot) => (move.place === 'workspace' ? null : move.threadId ?? null);

async function placeBot(move: PlaceBot): Promise<Bot | null> {
  if (move.place !== 'out') return seatBot(move.botId, move.workspaceId, chatOf(move));
  await unseatBot(move.botId, move.workspaceId, chatOf(move));
  return null;
}

/** Moves one of the person's bots in or out of a shared workspace or one of
 *  its chats. The bot the server answers with replaces the cached one (a
 *  removal is applied in place), and the workspace's lists, its chats'
 *  included, are read again. */
export function usePlaceBot() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: placeBot,
    onSuccess: (bot, move) => {
      queryClient.setQueryData<Bot[]>(queryKeys.bots.list(), (list) => list?.map((b) => {
        if (b.bot_id !== move.botId) return b;
        return bot ?? { ...b, seats: seatsWithout(b.seats ?? [], move.workspaceId, chatOf(move)) };
      }));
      void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.bots(move.workspaceId) });
    },
  });
}

/** One of the person's bots and where it is. `seat` lists its chats there. */
export interface MyBotPlace {
  bot: Bot;
  place: BotPlace;
  seat: BotSeat | null;
}

const NO_PLACES: MyBotPlace[] = [];

/**
 * The person's own bots and where each is in a shared workspace, seen from
 * `threadId` when given. `allowed`: the person may use bots there and the
 * workspace lets members bring theirs; while it does not, every bot is
 * `out`, since its seats there do not count.
 */
export function useMyBotPlaces(workspaceId: string | null | undefined, threadId?: string | null) {
  const { act } = useBotsInSharedAccess();
  const bots = useBots();
  const entry = useSharedEntry(workspaceId);
  const allowed = act && !!entry?.shared.member_bots;
  const list = act && workspaceId ? bots.data : undefined;
  // A workspace bot in the list is not the person's to seat: it is in
  // every chat of its workspace for everyone the workspace reaches.
  const places = useMemo(() => (!list?.length || !workspaceId ? NO_PLACES : list.filter((bot) => !bot.shared).map((bot) => {
    const seat = seatIn(bot, workspaceId);
    return { bot, seat, place: botPlace(bot, workspaceId, threadId) };
  })), [list, workspaceId, threadId]);
  return {
    bots: places,
    allowed,
    isPending: act && (entry === undefined || (bots.enabled && bots.isPending)),
    isError: act && bots.isError,
  };
}

const NO_SEATED: SeatedBot[] = [];
const NO_BOTS: Bot[] = [];

/** The bots of one chat of a shared workspace, as its composer and its Bots
 *  panel read them. */
export interface ChatBots {
  /** The person may read the bots here (`read`), and use their own (`act`). */
  access: BotsInSharedAccess;
  /** The workspace lets members bring their bots. */
  switchOn: boolean;
  /** Every bot that can be called in the chat, anyone's. */
  here: readonly SeatedBot[];
  /** The person's bots that are not in it, where one could join it: a chat
   *  shared with the workspace, the switch on, and the person may use bots.
   *  Empty anywhere else. */
  others: readonly Bot[];
  /** How many bots the person has. */
  ownCount: number;
  isPending: boolean;
  isError: boolean;
  refetch: () => void;
}

/**
 * The bots in one chat (`threadId`) of a shared workspace and the person's
 * bots that could join it. `shared`: the chat is shared with the workspace,
 * since a private one takes no bot. Nothing is read while `enabled` is off
 * or the chat has no id yet.
 */
export function useChatBots(
  workspaceId: string | null | undefined,
  threadId: string | null | undefined,
  { shared, enabled = true }: { shared: boolean; enabled?: boolean },
): ChatBots {
  const access = useBotsInSharedAccess();
  const entry = useSharedEntry(workspaceId);
  const on = enabled && !!threadId;
  const seated = useSeatedBots(workspaceId, { threadId, enabled: on });
  const mine = useMyBotPlaces(on ? workspaceId : null, threadId);
  const switchOn = !!entry?.shared.member_bots && (seated.data?.member_bots ?? true);
  const canJoin = on && shared && access.act && switchOn;
  const here = seated.data?.bots ?? NO_SEATED;
  const ownBots = mine.bots;
  const others = useMemo(() => {
    if (!canJoin || !ownBots.length) return NO_BOTS;
    const ids = new Set(here.map((b) => b.bot_id));
    const out = ownBots.flatMap(({ bot }) => (ids.has(bot.bot_id) ? [] : [bot]));
    return out.length ? out : NO_BOTS;
  }, [canJoin, ownBots, here]);
  return {
    access,
    switchOn,
    here,
    others,
    ownCount: ownBots.length,
    isPending: on && (seated.isPending || mine.isPending),
    isError: seated.isError || mine.isError,
    refetch: () => { void seated.refetch(); },
  };
}
