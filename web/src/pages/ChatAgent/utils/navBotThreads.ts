/**
 * Where the sidebar lists the threads a person's bots handed work to
 * (`botThreadsIn`), and what follows from it for the workspace tree.
 */
import type { QueryClient } from '@tanstack/react-query';
import { registerAuthReset } from '@/lib/authResets';
import { BOTS_FEATURE, botsQuery, useBots } from '@/hooks/useBots';
import { featuresQuery, isFeatureEnabled, useFeatureEnabled } from '@/hooks/useFeatures';
import type { Thread } from '@/types/api';
import { getNavPrefs, useNavPrefs, type BotThreadsPlace } from './navPrefs';

/** The workspace lists leave the bots' work out only while the Bots section
 *  can list it: with the bots unreadable (a failed read, nothing cached), the
 *  work goes back to its workspaces rather than to no list at all. */
function hidesBotWork(place: BotThreadsPlace, botsOn: boolean, botsUnreadable: boolean): boolean {
  return botsOn && place === 'bot' && !botsUnreadable;
}

/** Whether the workspace lists leave out the person's bots' handed-off
 *  threads, read outside render (the flag and the bots from the cache). */
export function navHidesBotWork(queryClient: QueryClient): boolean {
  const features = queryClient.getQueryData(featuresQuery.queryKey)?.features;
  const bots = queryClient.getQueryState(botsQuery.queryKey);
  return hidesBotWork(
    getNavPrefs().botThreadsIn,
    isFeatureEnabled(features, BOTS_FEATURE),
    bots?.status === 'error' && bots.data === undefined,
  );
}

/** `navHidesBotWork` in render. */
export function useNavHidesBotWork(): boolean {
  const botsOn = useFeatureEnabled(BOTS_FEATURE);
  const { data, isError } = useBots();
  return hidesBotWork(useNavPrefs().botThreadsIn, botsOn, isError && data === undefined);
}

/** Where the sidebar lists one thread. */
export interface ThreadPlaces {
  /** Under one of the person's bots, so opening it leaves its workspace's
   *  folder as it was. */
  underBot: boolean;
  /** In its workspace's thread list. */
  inWorkspace: boolean;
}

/**
 * Where the sidebar lists a thread, with bots on. A bot's conversation is
 * listed under the bot alone (no workspace list holds it); work one of the
 * person's bots handed off goes where `place` says. A colleague's bot in a
 * shared workspace has no row in the Bots section, so its threads are the
 * workspace's.
 */
export function threadPlaces(
  thread: Pick<Thread, 'bot_id' | 'bot_role'>,
  place: BotThreadsPlace,
  botIds: readonly string[],
): ThreadPlaces {
  if (thread.bot_role === 'conversation') {
    return { underBot: !!thread.bot_id && botIds.includes(thread.bot_id), inWorkspace: false };
  }
  const mine = thread.bot_role === 'work' && !!thread.bot_id && botIds.includes(thread.bot_id);
  return mine
    ? { underBot: place !== 'workspace', inWorkspace: place !== 'bot' }
    : { underBot: false, inWorkspace: true };
}

// What the workspace lists in hand were read for. Module state because those
// lists are shared by every panel, and a panel mounts long after a change
// (the phone's drawer mounts each time it opens).
let readFor: { hide: boolean; bots: ReadonlySet<string> } | null = null;
registerAuthReset(() => { readFor = null; });

/**
 * Whether the workspace lists in hand were read under another filter, and
 * so must be read again: the bots' threads went in or out of them, or a bot
 * of the person's whose work they left out is gone (the server clears its
 * marks, so its threads are the workspace's again). A bot added changes
 * nothing: it has handed nothing off yet. Records the filter now in force.
 * `botIds` is undefined while the bots are unread.
 */
export function botFilterMoved(hide: boolean, botIds: readonly string[] | undefined): boolean {
  const prev = readFor;
  const bots = botIds ? new Set(botIds) : prev?.bots ?? new Set<string>();
  readFor = { hide, bots };
  if (!prev) return false;
  if (prev.hide !== hide) return true;
  return hide && [...prev.bots].some((id) => !bots.has(id));
}
