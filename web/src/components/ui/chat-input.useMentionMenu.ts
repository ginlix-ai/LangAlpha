import { useMemo } from 'react';
import { queryOptions, useQuery } from '@tanstack/react-query';
import { searchConversations, type SearchResponse } from '@/api/search';
import { useBots, useBotThreads } from '@/hooks/useBots';
import { useSharedWorkspaceIds } from '@/hooks/useSharedWorkspaces';
import { conversationBotOf } from '@/lib/bots';
import { queryKeys } from '@/lib/queryKeys';
import { matchesAllWords, queryWords } from '@/lib/textMatch';
import { useDebouncedValue } from '@/lib/useDebouncedValue';
import { isThreadHandle } from '@/pages/ChatAgent/utils/threadHandleShape';
import { sentMessageWords, threadName } from '@/pages/ChatAgent/components/messageList/sentMessage';
import { recentThreadsQuery, workspaceThreadsQuery } from '@/pages/ChatAgent/utils/threadQueries';
import type { Thread } from '@/types/api';
import type { Bot } from '@/types/bots';
import { mentionGroups, spoken, type MentionableBot, type MentionThread } from './chat-input.mentionMenu';

/** Newest threads read per list, the page the command palette reads. */
const NEWEST = 50;
const SEARCH_LIMIT = 10;
/** Longer than the gap between keystrokes, as the palette's search waits. */
const SEARCH_REST_MS = 250;

const NO_BOTS: Bot[] = [];
const NO_THREADS: Thread[] = [];

const threadSearch = (q: string) => queryOptions({
  queryKey: queryKeys.threads.search({ q, kinds: 'threads', limit: SEARCH_LIMIT }),
  queryFn: ({ signal }) => searchConversations({ q, kinds: 'threads', limit: SEARCH_LIMIT }, { signal }),
  staleTime: 30_000,
  // The lists already answer, and the next keystroke asks again.
  retry: false,
});

/** Where the composer writes. */
export interface MentionPlace {
  threadId: string | null;
  /** The workspace its turn runs in; null for the Chief of Staff's, whose Home is no place of its own here. */
  workspaceId: string | null;
}

/** The thread as the menu lists it, or null for one no agent is told of by a
 *  link: a bot's own chat, which is the bot, or a group chat. */
function listed(thread: Thread): MentionThread | null {
  if (thread.bot_role === 'conversation' || thread.group_chat) return null;
  return {
    threadId: thread.thread_id,
    handle: thread.handle ?? null,
    // A handle is unique to its owner: another member's may be the reader's own
    // thread too, so a shared workspace's thread goes by its id.
    ref: thread.shared ? thread.thread_id : thread.handle || thread.thread_id,
    title: threadName(thread),
    workspaceId: thread.workspace_id,
    updatedAt: thread.updated_at ?? '',
  };
}

/**
 * The `@` menu's groups for what is typed, and what is still on its way.
 *
 * It offers only what the turn's agent can reach. In a shared workspace, or a
 * chat with its bot, that is the workspace's own threads the members share:
 * its agent neither reads a member's other threads nor messages their bots.
 * Anywhere else it is the person's own threads and bots, never a shared
 * workspace's. A workspace counts as shared until it is known not to be, since
 * its members would read the title of a thread named there. `confinedTo` is
 * that workspace, which the send holds what it names to as well. Nothing is
 * asked for before the menu first opens.
 *
 * `files` are listed ahead of the rest, null while they load; undefined where
 * the menu lists none (`mentionGroups`).
 */
export function useMentionMenu({ threadId, workspaceId }: MentionPlace, open: boolean, query: string, files?: readonly string[] | null) {
  const { data: cachedBots = NO_BOTS, enabled: botsOn, isPending: botsPending } = useBots();
  // The list stays cached after the feature is turned off.
  const allBots = botsOn ? cachedBots : NO_BOTS;
  const chatBot = conversationBotOf(allBots, threadId);
  const { ids: sharedIds, pending: sharedPending } = useSharedWorkspaceIds();
  const ownBotId = chatBot && !chatBot.shared ? chatBot.bot_id : null;
  const personal = !workspaceId || !!ownBotId || (sharedIds && !sharedIds.has(workspaceId));
  const confinedTo = chatBot?.shared?.workspace_id ?? (personal ? null : workspaceId);
  const hereWorkspaceId = confinedTo ?? (ownBotId ? null : workspaceId);

  const listsFiles = files !== undefined;
  const typed = query.trim().toLowerCase();
  // Beside files, threads and bots wait for a handle.
  const listing = open && (!listsFiles || typed !== '');
  const byBot = useBotThreads(ownBotId ?? '', NEWEST, listing && !!ownBotId);
  const byWorkspace = useQuery({ ...workspaceThreadsQuery(hereWorkspaceId ?? '', NEWEST), enabled: listing && !!hereWorkspaceId });
  const recent = useQuery({ ...recentThreadsQuery(NEWEST), enabled: listing && !confinedTo });

  const rested = useDebouncedValue(typed, SEARCH_REST_MS);
  // A hit does not say whether it is a shared workspace's, so it waits until that is known.
  const searching = open && !!sharedIds && !confinedTo && typed !== '';
  const settled = searching && rested === typed;
  // The server finds a handle only as it is spelled, and a title by its words.
  // One word is both.
  const spelled = useQuery({ ...threadSearch(rested), enabled: settled });
  const byWords = useQuery({ ...threadSearch(spoken(rested).trim()), enabled: settled && !listsFiles && rested.includes('-') });

  // The page of the chat left behind stands in while this bot's comes.
  const botThreads = byBot.isPlaceholderData ? undefined : byBot.data;
  const bots = useMemo((): MentionableBot[] => (confinedTo ? [] : allBots
    .filter((bot) => !bot.shared && bot.thread_id && bot.bot_id !== ownBotId)
    .map((bot) => ({
      botId: bot.bot_id, name: bot.name, handle: bot.handle, avatar: bot.settings.avatar, lastAt: bot.last_message?.at ?? '',
    }))), [allBots, confinedTo, ownBotId]);

  const groups = useMemo(() => {
    if (!open) return [];
    const listedOf = (threads: readonly Thread[]) => threads.filter((t) => !!confinedTo || !t.shared).map(listed).filter((t) => t !== null);
    // A search put right answers another query than the one typed.
    const hitsOf = (answer: SearchResponse | undefined) => (settled && answer && !answer.corrected ? answer.threads : []);
    const whole = isThreadHandle(typed);
    const typedWords = queryWords(spoken(typed));
    const found = [...hitsOf(byWords.data), ...hitsOf(spelled.data)]
      .filter((hit) => hit.bot_role !== 'conversation' && !hit.archived)
      .map((hit): MentionThread & { inPlace: boolean } => ({
        threadId: hit.thread_id, handle: hit.handle ?? null, ref: hit.handle || hit.thread_id,
        title: hit.has_title ? hit.title : sentMessageWords(hit.title),
        workspaceId: hit.workspace_id, updatedAt: hit.updated_at,
        // Found by neither its title nor the handle it has now, so by one it had.
        formerly: whole && !hit.handle?.startsWith(typed) && !matchesAllWords(hit.title, typedWords),
        inPlace: ownBotId ? hit.bot_id === ownBotId : hit.workspace_id === hereWorkspaceId,
      }));
    const offered = (threads: readonly MentionThread[]) => threads.filter((t) => t.threadId !== threadId && (!!confinedTo || !sharedIds?.has(t.workspaceId)));

    const rows = (ownBotId ? botThreads : byWorkspace.data)?.threads ?? NO_THREADS;
    // A thread its starter keeps private would be named to every member.
    const place = listedOf(rows.filter((t) => t.shared?.shared_with_workspace !== false));
    return mentionGroups({
      query,
      here: ownBotId || hereWorkspaceId ? offered([...place, ...found.filter((t) => t.inPlace)]) : null,
      elsewhere: confinedTo ? [] : offered([...listedOf(recent.data?.threads ?? NO_THREADS), ...found]),
      bots,
      files,
    });
  }, [open, query, typed, settled, files, threadId, ownBotId, hereWorkspaceId, confinedTo, sharedIds, bots, botThreads, byWorkspace.data, recent.data, spelled.data, byWords.data]);

  const botsAwaited = botsOn && botsPending;
  const pending = (open && files === null) || (listing && (
    sharedPending || botsAwaited
    || byBot.isLoading || (!!ownBotId && byBot.isPlaceholderData) || byWorkspace.isLoading || recent.isLoading
    || (searching && (!settled || spelled.isLoading || byWords.isLoading))));

  /** What is typed may be the handle of a row on its way, which then leads. */
  const handlePending = pending && typed !== '' && (botsAwaited || isThreadHandle(typed));

  return { groups, bots, pending, handlePending, confinedTo, inBotChat: ownBotId ? chatBot?.name ?? null : null };
}
