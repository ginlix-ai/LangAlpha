/**
 * The person's bots and the threads each handed work to, read through React
 * Query. Nothing here asks the server while the `bots` feature is off: its
 * routes answer 404 then.
 */
import {
  keepPreviousData, queryOptions, skipToken, useMutation, useQuery, useQueryClient, type QueryCache, type QueryClient,
} from '@tanstack/react-query';
import {
  createBot, deleteBot, getBotOptions, listBotThreads, listBots, updateBot, uploadBotPhoto,
} from '@/api/bots';
import { applyBotPatch, conversationBotOf, revertBotPatch } from '@/lib/bots';
import { queryKeys } from '@/lib/queryKeys';
import { retryUnlessClientError } from '@/api/errors';
import type { Thread, User } from '@/types/api';
import type { Bot, BotCreate, BotPatch } from '@/types/bots';
import { useFeatureEnabled } from './useFeatures';
import { useWorkspaces } from './useWorkspaces';

export const BOTS_FEATURE = 'bots';

/**
 * The bots' conversation rows as an ordinary thread list under the threads
 * prefix, which every thread-row patch, the lifecycle seeding and the cached
 * row readers reach. The bots list's own `conversation` is only how they
 * arrive: `botsQuery` writes them here on each read, and nothing reads them
 * off a bot.
 */
const botConversationsQuery = queryOptions<{ threads: Thread[] }>({
  queryKey: queryKeys.threads.botConversations(),
  queryFn: skipToken,
});

export const botsQuery = queryOptions({
  queryKey: queryKeys.bots.list(),
  queryFn: async ({ client, signal }) => {
    const bots = await listBots(signal);
    // `clear()` on a sign-out or a switch of account aborts a read in flight:
    // its rows are the last account's, and stay out of the next one's cache.
    if (!signal.aborted) {
      client.setQueryData(botConversationsQuery.queryKey, { threads: bots.flatMap((b) => b.conversation ?? []) });
    }
    return bots;
  },
  staleTime: 60_000,
  retry: retryUnlessClientError,
});

/**
 * The cache as a save starts, to tell when it answers whether it was cleared
 * meanwhile (a sign-out or a switch of account): a save of the last account's
 * then writes nothing into the next one's cache. The bots list's entry alone
 * misses a save begun before any list was read, so the signed-in person is
 * read too, as the thread handles read them.
 */
interface CacheMark {
  entry: ReturnType<QueryCache['find']>;
  me: string | undefined;
}

function cacheMark(queryClient: QueryClient): CacheMark {
  return {
    entry: queryClient.getQueryCache().find({ queryKey: queryKeys.bots.list(), exact: true }),
    me: queryClient.getQueryData<User>(queryKeys.user.me())?.user_id,
  };
}

function sameCache(queryClient: QueryClient, mark: CacheMark | undefined): boolean {
  const now = cacheMark(queryClient);
  return !!mark && mark.entry === now.entry && mark.me === now.me;
}

/** A bot's conversation row as the server just gave it, in place of the
 *  one kept, or added. */
function putConversation(queryClient: QueryClient, bot: Bot) {
  const row = bot.conversation;
  if (!row) return;
  queryClient.setQueryData(botConversationsQuery.queryKey, (data) => data && {
    threads: data.threads.some((t) => t.thread_id === row.thread_id)
      ? data.threads.map((t) => (t.thread_id === row.thread_id ? row : t))
      : [...data.threads, row],
  });
}

/**
 * The bots, while the feature is on; `enabled` says whether it is. `fresh`
 * reads the list again when the view mounts, for a page showing what can
 * change elsewhere (a description the bot wrote). Only the fields callers
 * read are taken off the query, so a caller re-renders for those alone.
 */
export function useBots({ fresh = false }: { fresh?: boolean } = {}) {
  const enabled = useFeatureEnabled(BOTS_FEATURE);
  const { data, isPending, isError, refetch } = useQuery({
    ...botsQuery, enabled, ...(fresh ? { refetchOnMount: 'always' as const } : {}),
  });
  // Keeps the conversations' rows in the cache for as long as the list is.
  useQuery(botConversationsQuery);
  return { data, isPending, isError, refetch, enabled };
}

/** One bot, read from the list. */
export function useBot(botId: string | null | undefined, options: { fresh?: boolean } = {}) {
  const query = useBots(options);
  const bot = botId ? query.data?.find((b) => b.bot_id === botId) : undefined;
  return { ...query, bot };
}

/**
 * The bot whose conversation `threadId` is, from the bots list: what a hand-off
 * from that thread is named by. Undefined for any other thread, and for a bot
 * since deleted, whose work then names its starter as it did before.
 */
export function useConversationBot(threadId: string | null | undefined): Bot | undefined {
  const { data } = useBots();
  return conversationBotOf(data, threadId);
}

/** A bot's conversation row, as every thread patch has left it. */
export function useBotConversation(threadId: string | null | undefined): Thread | undefined {
  const { data } = useQuery({
    ...botConversationsQuery,
    select: (rows) => (threadId ? rows.threads.find((t) => t.thread_id === threadId) : undefined),
  });
  return data;
}

/** The threads a bot handed work to, newest `limit` first. */
export function useBotThreads(botId: string, limit: number, enabled = true) {
  return useQuery({
    queryKey: queryKeys.threads.botPage(botId, limit),
    queryFn: () => listBotThreads(botId, limit),
    enabled,
    staleTime: 30_000,
    // "Show more" asks for a longer page; the rows already shown stay while it comes.
    placeholderData: keepPreviousData,
  });
}

function replaceBot(list: Bot[] | undefined, bot: Bot): Bot[] | undefined {
  return list?.map((b) => (b.bot_id === bot.bot_id ? bot : b));
}

export function useCreateBot() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (body: BotCreate) => createBot(body),
    onMutate: () => ({ mark: cacheMark(queryClient) }),
    onSuccess: (bot, _body, context) => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.bots.list() });
      if (!sameCache(queryClient, context.mark)) return;
      queryClient.setQueryData<Bot[]>(queryKeys.bots.list(), (list) =>
        list && !list.some((b) => b.bot_id === bot.bot_id) ? [...list, bot] : list);
      putConversation(queryClient, bot);
    },
  });
}

/**
 * One bot's saves go out one at a time, in the order made (a photo's too):
 * each sends a whole key, so two in flight at once could land in either
 * order and the older undo the newer.
 */
const botSaves = (botId: string) => ({ scope: { id: `bot:${botId}` }, mutationKey: queryKeys.bots.save(botId) });

/** Another save of the bot is still to land, whose answer is the newer. */
function laterSave(queryClient: QueryClient, botId: string): boolean {
  return queryClient.isMutating({ mutationKey: queryKeys.bots.save(botId) }) > 1;
}

/**
 * Saves part of a bot. The list shows the change at once and takes back that
 * change alone if the server refuses it, so another save made meanwhile
 * stands; the caller reads the refusal off the mutation. A save's answer
 * replaces the bot only when no later save of it is queued behind, so it
 * never draws over a newer change still on its way.
 */
export function useUpdateBot(botId: string) {
  const queryClient = useQueryClient();
  const mapBot = (map: (bot: Bot) => Bot) => queryClient.setQueryData<Bot[]>(
    queryKeys.bots.list(),
    (list) => list?.map((b) => (b.bot_id === botId ? map(b) : b)),
  );
  return useMutation({
    ...botSaves(botId),
    mutationFn: (patch: BotPatch) => updateBot(botId, patch),
    onMutate: async (patch) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.bots.list() });
      const before = queryClient.getQueryData<Bot[]>(queryKeys.bots.list())?.find((b) => b.bot_id === botId);
      mapBot((b) => applyBotPatch(b, patch));
      return { before, mark: cacheMark(queryClient) };
    },
    onError: (_err, patch, context) => {
      const before = context?.before;
      if (before && sameCache(queryClient, context.mark)) mapBot((b) => revertBotPatch(b, before, patch));
    },
    onSuccess: (bot, _patch, context) => {
      if (!sameCache(queryClient, context.mark)) return;
      putConversation(queryClient, bot);
      if (laterSave(queryClient, botId)) return;
      queryClient.setQueryData<Bot[]>(queryKeys.bots.list(), (list) => replaceBot(list, bot));
    },
    onSettled: () => {
      if (!laterSave(queryClient, botId)) void queryClient.invalidateQueries({ queryKey: queryKeys.bots.list() });
    },
  });
}

/**
 * What a bot can be set to on this server: its profiles with their tool
 * words and switches, the default profile, and whether a photo can be
 * stored. Read while the feature is on; it changes only with a deploy.
 */
export function useBotOptions() {
  const enabled = useFeatureEnabled(BOTS_FEATURE);
  return useQuery({
    queryKey: queryKeys.bots.options(),
    queryFn: ({ signal }) => getBotOptions(signal),
    enabled,
    staleTime: 10 * 60_000,
    retry: retryUnlessClientError,
  });
}

/** Sets a bot's photo, in turn with its other saves; the bot the server
 *  answers with takes its place in the list. A list read in flight is
 *  stopped first, as a save's is, so it cannot land over the photo. */
export function useUploadBotPhoto(botId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    ...botSaves(botId),
    mutationFn: (file: File) => uploadBotPhoto(botId, file),
    onMutate: async () => {
      await queryClient.cancelQueries({ queryKey: queryKeys.bots.list() });
      return { mark: cacheMark(queryClient) };
    },
    onSuccess: (bot, _file, context) => {
      if (!sameCache(queryClient, context.mark)) return;
      putConversation(queryClient, bot);
      if (laterSave(queryClient, botId)) return;
      queryClient.setQueryData<Bot[]>(queryKeys.bots.list(), (list) => replaceBot(list, bot));
    },
    onSettled: () => {
      if (!laterSave(queryClient, botId)) void queryClient.invalidateQueries({ queryKey: queryKeys.bots.list() });
    },
  });
}

/** Deletes a bot: its conversation is archived and the threads it handed
 *  work to stay where they are, unmarked. */
export function useDeleteBot() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (bot: Bot) => deleteBot(bot.bot_id),
    onSuccess: (_data, bot) => {
      queryClient.setQueryData<Bot[]>(queryKeys.bots.list(), (list) => list?.filter((b) => b.bot_id !== bot.bot_id));
      queryClient.setQueryData(botConversationsQuery.queryKey, (data) => data && {
        threads: data.threads.filter((t) => t.thread_id !== bot.thread_id),
      });
      queryClient.removeQueries({ queryKey: queryKeys.threads.byBot(bot.bot_id) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.bots.list() });
      if (bot.thread_id) void queryClient.invalidateQueries({ queryKey: queryKeys.threads.detail(bot.thread_id) });
    },
  });
}

/** The workspaces a bot can live in or hand work to: every one on the
 *  list's first page but Home. */
export function useBotWorkspaces() {
  const { data } = useWorkspaces({ limit: 100 });
  return (data?.workspaces ?? []).filter((w) => !w.is_home);
}
