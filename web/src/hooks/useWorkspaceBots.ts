/**
 * The workspace bots of the viewer's shared workspaces, and where they may
 * make one, read through React Query. The people of a workspace meet its bots
 * in their own bots list (`useBots`); this list is for a bot's settings page
 * and the create flow. Nothing here asks the server while the
 * `workspace_bots` feature or shared workspaces are off: its routes answer
 * 404 then.
 */
import { useCallback, useMemo, useRef, useState } from 'react';
import { CancelledError, queryOptions, useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query';
import {
  createWorkspaceBot, deleteWorkspaceBot, getWorkspaceBotMemory, listWorkspaceBotCalls, listWorkspaceBots, moveWorkspaceBot,
  openWorkspaceBotChat, putWorkspaceBotMemory, resetWorkspaceBot, updateWorkspaceBot, uploadWorkspaceBotPhoto,
} from '@/api/workspaceBots';
import { apiErrorObject, apiErrorStatus, retryUnlessClientError } from '@/api/errors';
import { refreshBots } from '@/lib/artifactCache';
import { startBotCallsOver } from '@/lib/botCallsCache';
import { applyBotPatch } from '@/lib/bots';
import { queryKeys } from '@/lib/queryKeys';
import type { Bot } from '@/types/bots';
import type {
  BotWorkspace, WorkspaceBot, WorkspaceBotCall, WorkspaceBotCallsPage, WorkspaceBotCreate, WorkspaceBotMemory, WorkspaceBotPatch, WorkspaceBotsMayMake,
  WorkspaceBotsResponse,
} from '@/types/workspaceBots';
import { useFeatureEnabled } from './useFeatures';
import { useSharedWorkspaces, useSharedWorkspacesEnabled } from './useSharedWorkspaces';

export const WORKSPACE_BOTS_FEATURE = 'workspace_bots';

export const workspaceBotsQuery = queryOptions({
  queryKey: queryKeys.workspaceBots.list(),
  queryFn: ({ signal }) => listWorkspaceBots({ signal }),
  staleTime: 60_000,
  retry: retryUnlessClientError,
});

/** Whether the workspace bot routes can answer for this account: the feature
 *  on, and shared workspaces on for it. */
export function useWorkspaceBotsOn(): boolean {
  const on = useFeatureEnabled(WORKSPACE_BOTS_FEATURE);
  return useSharedWorkspacesEnabled() && on;
}

const NO_MAY_MAKE: WorkspaceBotsMayMake = { workspace_ids: [] };

/** The cached list response with its bots changed. */
function mapBots(queryClient: QueryClient, map: (bots: WorkspaceBot[]) => WorkspaceBot[]) {
  queryClient.setQueryData<WorkspaceBotsResponse>(queryKeys.workspaceBots.list(), (res) =>
    res && { ...res, bots: map(res.bots) });
}

/** The workspace bots the viewer reaches and where they may make one;
 *  `enabled` says whether they can be read at all. `fresh` reads them again
 *  when the view mounts. */
export function useWorkspaceBots({ fresh = false }: { fresh?: boolean } = {}) {
  const enabled = useWorkspaceBotsOn();
  const { data, isPending, isError, refetch } = useQuery({
    ...workspaceBotsQuery, enabled, ...(fresh ? { refetchOnMount: 'always' as const } : {}),
  });
  // A list kept from before the feature went off answers for nothing now.
  const res = enabled ? data : undefined;
  return {
    data: res?.bots, mayMake: res?.may_make ?? NO_MAY_MAKE,
    isPending: enabled && isPending, isError, refetch, enabled,
  };
}

/** One workspace bot, read from the list. */
export function useWorkspaceBot(botId: string | null | undefined, options: { fresh?: boolean } = {}) {
  const query = useWorkspaceBots(options);
  const bot = botId ? query.data?.find((b) => b.bot_id === botId) : undefined;
  return { ...query, bot };
}

/**
 * The shared workspaces the viewer may make a bot in, as the server says in
 * the list response, named as their list names them, in that list's order.
 * Empty while the feature is off, so the create flow shows no choice and
 * stays as it always was.
 */
export function useBotWorkspaceChoices(): BotWorkspace[] {
  const { data, mayMake } = useWorkspaceBots();
  const shared = useSharedWorkspaces().data?.workspaces;
  if (!data || !shared) return [];
  const allowed = new Set(mayMake.workspace_ids);
  return shared
    .filter((entry) => allowed.has(entry.workspace.workspace_id))
    .map((entry) => ({ workspace_id: entry.workspace.workspace_id, name: entry.workspace.name }));
}

function putBot(queryClient: QueryClient, bot: WorkspaceBot) {
  mapBots(queryClient, (list) => (list.some((b) => b.bot_id === bot.bot_id)
    ? list.map((b) => (b.bot_id === bot.bot_id ? bot : b))
    : [...list, bot]));
}

/** What a workspace's seated bots read changes when a bot joins or leaves it. */
function rereadSeats(queryClient: QueryClient, workspaceId: string) {
  void queryClient.invalidateQueries({ queryKey: queryKeys.sharedWorkspaces.bots(workspaceId) });
}

export function useCreateWorkspaceBot() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (body: WorkspaceBotCreate) => createWorkspaceBot(body),
    onSuccess: (bot) => {
      putBot(queryClient, bot);
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      refreshBots(queryClient);
      rereadSeats(queryClient, bot.workspace.workspace_id);
    },
  });
}

/** A workspace bot as the server will hold it after a patch: its own fields
 *  as a person's bot takes them, and its model and effort. */
export function applyWorkspaceBotPatch(bot: WorkspaceBot, patch: WorkspaceBotPatch): WorkspaceBot {
  const { model, effort, ...own } = patch;
  return {
    ...bot,
    ...applyBotPatch(bot, own),
    ...(model !== undefined ? { llm_model: model } : {}),
    ...(effort !== undefined ? { reasoning_effort: effort } : {}),
  };
}

/** One bot's saves go out one at a time, in the order made, so an older one
 *  never lands over a newer. */
const botSaves = (botId: string) => ({
  scope: { id: `workspace-bot:${botId}` }, mutationKey: queryKeys.workspaceBots.save(botId),
});

function laterSave(queryClient: QueryClient, botId: string): boolean {
  return queryClient.isMutating({ mutationKey: queryKeys.workspaceBots.save(botId) }) > 1;
}

/**
 * Saves part of a workspace bot. The list shows the change at once and goes
 * back to the bot as it was if the server refuses it; the caller reads the
 * refusal off the mutation.
 */
export function useUpdateWorkspaceBot(botId: string) {
  const queryClient = useQueryClient();
  const mapBot = (map: (bot: WorkspaceBot) => WorkspaceBot) => mapBots(
    queryClient, (list) => list.map((b) => (b.bot_id === botId ? map(b) : b)),
  );
  return useMutation({
    ...botSaves(botId),
    mutationFn: (patch: WorkspaceBotPatch) => updateWorkspaceBot(botId, patch),
    onMutate: async (patch) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.workspaceBots.list() });
      const before = queryClient.getQueryData<WorkspaceBotsResponse>(queryKeys.workspaceBots.list())
        ?.bots.find((b) => b.bot_id === botId);
      mapBot((b) => applyWorkspaceBotPatch(b, patch));
      return { before };
    },
    onError: (_err, _patch, context) => {
      const before = context?.before;
      if (before && !laterSave(queryClient, botId)) mapBot(() => before);
    },
    onSuccess: (bot) => {
      if (!laterSave(queryClient, botId)) putBot(queryClient, bot);
    },
    onSettled: () => {
      if (laterSave(queryClient, botId)) return;
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      refreshBots(queryClient);
    },
  });
}

/** Sets a workspace bot's photo, in turn with its other saves. */
export function useUploadWorkspaceBotPhoto(botId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    ...botSaves(botId),
    mutationFn: (file: File) => uploadWorkspaceBotPhoto(botId, file),
    onMutate: () => queryClient.cancelQueries({ queryKey: queryKeys.workspaceBots.list() }),
    onSuccess: (bot) => {
      if (!laterSave(queryClient, botId)) putBot(queryClient, bot);
    },
    onSettled: () => {
      if (laterSave(queryClient, botId)) return;
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      refreshBots(queryClient);
    },
  });
}

export function useDeleteWorkspaceBot() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (bot: WorkspaceBot) => deleteWorkspaceBot(bot.bot_id),
    onSuccess: (_data, bot) => {
      mapBots(queryClient, (list) => list.filter((b) => b.bot_id !== bot.bot_id));
      queryClient.removeQueries({ queryKey: queryKeys.workspaceBots.memory(bot.bot_id) });
      queryClient.removeQueries({ queryKey: queryKeys.workspaceBots.calls(bot.bot_id) });
      queryClient.removeQueries({ queryKey: queryKeys.botMemory.one(bot.bot_id) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      refreshBots(queryClient);
      rereadSeats(queryClient, bot.workspace.workspace_id);
    },
  });
}

/** Starts the bot over in every group chat; the workspace's memory and
 *  everyone's own chats with it stay. */
export function useResetWorkspaceBot(botId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    ...botSaves(botId),
    mutationFn: () => resetWorkspaceBot(botId),
    onSuccess: (bot) => {
      putBot(queryClient, bot);
      refreshBots(queryClient);
      // The calls held name conversations the bot has now left.
      startBotCallsOver(queryClient, botId);
    },
  });
}

/** Moves a workspace bot to another workspace. Its private chats there stay
 *  behind as ordinary threads, so the viewer's bots list row is read again
 *  for the chat it has now (none yet). */
export function useMoveWorkspaceBot(botId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    ...botSaves(botId),
    mutationFn: (workspaceId: string) => moveWorkspaceBot(botId, workspaceId),
    onMutate: () => queryClient.cancelQueries({ queryKey: queryKeys.workspaceBots.list() }),
    onSuccess: (bot) => {
      const from = queryClient.getQueryData<WorkspaceBotsResponse>(queryKeys.workspaceBots.list())
        ?.bots.find((b) => b.bot_id === botId)?.workspace.workspace_id;
      putBot(queryClient, bot);
      queryClient.removeQueries({ queryKey: queryKeys.workspaceBots.memory(botId) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      startBotCallsOver(queryClient, botId);
      refreshBots(queryClient);
      if (from) rereadSeats(queryClient, from);
      rereadSeats(queryClient, bot.workspace.workspace_id);
    },
  });
}

/** Between reads while a call is open that no event will close. */
const OPEN_CALL_ASK_MS = 8_000;

const isOpen = (call: WorkspaceBotCall): boolean => call.status === 'queued' || call.status === 'running';

/** A call whose next step the feed says nothing of: one waiting to start may
 *  be dropped, and one made in another workspace runs in a conversation
 *  nobody is sent events for. */
const movesUnheard = (call: WorkspaceBotCall): boolean =>
  call.status === 'queued' || (call.status === 'running' && call.outside);

/** The calls read so far, newest first, and what reads the ones before them:
 *  null once there are none. */
interface CallsWindow {
  calls: WorkspaceBotCall[];
  older: string | null;
}

/**
 * Reads the newest page and puts it over what was read. It reads on past that
 * page only until it meets the calls already held and has passed every one of
 * them still open, so the older pages a reader has scrolled through stay,
 * unread again. `held` is asked after each page, for an older page may join
 * on meanwhile.
 */
async function readNewest(
  read: (before: string | null) => Promise<WorkspaceBotCallsPage>, held: () => CallsWindow | undefined,
): Promise<CallsWindow> {
  let page = await read(null);
  const calls = [...page.calls];
  for (;;) {
    const window: CallsWindow = { calls, older: page.next_cursor };
    const was = held();
    if (!was?.calls.length || !page.next_cursor) return window;
    const ids = new Set(calls.map((call) => call.post_id));
    const met = was.calls.findLastIndex((call) => ids.has(call.post_id));
    const rest = was.calls.slice(met + 1);
    if (!rest.length) return window;
    if (met >= 0 && !rest.some(isOpen)) return { calls: [...calls, ...rest], older: was.older };
    // Past the oldest one held: what is left of them is no longer there.
    if (calls[calls.length - 1]?.created_at < was.calls[was.calls.length - 1].created_at) return window;
    page = await read(page.next_cursor);
    calls.push(...page.calls);
  }
}

const NO_CALLS: WorkspaceBotCall[] = [];

/**
 * The calls to a workspace bot from the group chats the viewer reaches,
 * oldest first, the newest page read first and older ones joined on by
 * `loadOlder`. The feed's posts and runs have the newest read again
 * (`feedClient.ts`); it asks on its own only while a call is open that no
 * event closes. `gone` once the server says the bot is out of the viewer's
 * reach, whatever was read before. Calls the viewer may no longer read leave
 * through `lib/botCallsCache.ts`; `workspaceId` is where the bot lives.
 */
export function useWorkspaceBotCalls(botId: string, workspaceId: string) {
  const queryClient = useQueryClient();
  const query = useQuery({
    queryKey: queryKeys.workspaceBots.calls(botId),
    queryFn: ({ signal, queryKey }) => readNewest(
      (before) => listWorkspaceBotCalls(botId, { before, signal }),
      () => queryClient.getQueryData<CallsWindow>(queryKey),
    ),
    // An event only marks a page off screen: it is read as it opens.
    refetchOnMount: 'always',
    refetchInterval: ({ state }) => (
      apiErrorStatus(state.error) !== 404 && state.data?.calls.some(movesUnheard) ? OPEN_CALL_ASK_MS : false
    ),
    retry: retryUnlessClientError,
    meta: { workspaceId },
  });
  const { refetch } = query;
  const gone = apiErrorStatus(query.error) === 404;
  const window = gone ? undefined : query.data;
  const calls = useMemo(() => (window ? [...window.calls].reverse() : NO_CALLS), [window]);

  const [loadingOlder, setLoadingOlder] = useState(false);
  const [olderFailed, setOlderFailed] = useState(false);
  const reading = useRef<Promise<boolean> | null>(null);
  /** Resolves whether older calls were joined on. */
  const loadOlder = useCallback((): Promise<boolean> => {
    if (reading.current) return reading.current;
    const key = queryKeys.workspaceBots.calls(botId);
    const before = queryClient.getQueryData<CallsWindow>(key)?.older;
    if (!before) return Promise.resolve(false);
    setLoadingOlder(true);
    setOlderFailed(false);
    // A query under the page's own, so what drops the page's read drops this.
    reading.current = queryClient.fetchQuery({
      queryKey: [...key, before],
      queryFn: ({ signal }) => listWorkspaceBotCalls(botId, { before, signal }),
      gcTime: 0,
      retry: retryUnlessClientError,
    })
      .then((page) => {
        let joined = false;
        queryClient.setQueryData<CallsWindow>(key, (now) => {
          // The window ends elsewhere now (read anew meanwhile): joined on
          // there, the page would leave a gap. Scrolling asks again.
          if (now?.older !== before) return now;
          const held = new Set(now.calls.map((call) => call.post_id));
          const more = page.calls.filter((call) => !held.has(call.post_id));
          joined = more.length > 0;
          return { calls: [...now.calls, ...more], older: page.next_cursor };
        });
        return joined;
      }, (err) => {
        if (err instanceof CancelledError) return false;
        setOlderFailed(true);
        // The newest page's read is what says the bot is gone.
        if (apiErrorStatus(err) === 404) void refetch();
        return false;
      })
      .finally(() => {
        reading.current = null;
        setLoadingOlder(false);
      });
    return reading.current;
  }, [queryClient, botId, refetch]);

  return {
    calls,
    isPending: query.isPending,
    gone,
    /** The first read failed; a later one leaves the calls that were read. */
    failed: query.isError && !query.data && !gone,
    refetch,
    hasOlder: !!window?.older,
    loadingOlder,
    olderFailed,
    loadOlder,
  };
}

/** The memory of a workspace bot's workspace, which everyone the workspace
 *  reaches may read (only editors write it). Read again on each visit, since
 *  the agent writes it as it works. */
export function useWorkspaceBotMemory(botId: string, enabled: boolean) {
  return useQuery({
    queryKey: queryKeys.workspaceBots.memory(botId),
    queryFn: ({ signal }) => getWorkspaceBotMemory(botId, signal),
    enabled,
    refetchOnMount: 'always',
    retry: retryUnlessClientError,
  });
}

export function useSaveWorkspaceBotMemory(botId: string) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ content, workspaceId, modifiedAt }: { content: string; workspaceId: string; modifiedAt: string | null }) =>
      putWorkspaceBotMemory(botId, content, workspaceId, modifiedAt),
    onSuccess: (memory) => queryClient.setQueryData<WorkspaceBotMemory>(queryKeys.workspaceBots.memory(botId), memory),
    // The bot moved since the memory was read: read where it lives now.
    onError: (err) => {
      if (apiErrorObject(err)?.type !== 'bot_moved') return;
      queryClient.removeQueries({ queryKey: queryKeys.workspaceBots.memory(botId) });
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceBots.list() });
      refreshBots(queryClient);
    },
  });
}

/**
 * Opens the viewer's private chat with a workspace bot, made on the first
 * ask. Its bots list row takes the chat at once, so a second click opens it
 * without asking again, and the list is read again for its conversation row.
 */
export function useOpenWorkspaceBotChat() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (botId: string) => openWorkspaceBotChat(botId),
    onSuccess: async (chat, botId) => {
      // A read begun before the chat was made would land over it.
      await queryClient.cancelQueries({ queryKey: queryKeys.bots.list() });
      queryClient.setQueryData<Bot[]>(queryKeys.bots.list(), (list) => list?.map((b) => (
        b.bot_id === botId ? { ...b, thread_id: chat.thread_id, thread_workspace_id: chat.workspace_id } : b
      )));
      refreshBots(queryClient);
    },
  });
}
