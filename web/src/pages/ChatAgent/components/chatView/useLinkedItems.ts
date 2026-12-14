import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useConversationBot } from '@/hooks/useBots';
import { automationsSavedFromQuery, threadDetailQuery, useLiveThread } from '../../utils/threadQueries';
import { linkedItemsOf, type LinkedItem, type LinkedThread } from './linkedThreads';

/**
 * The thread's links (`linkedItemsOf`): its record's origin, the automations
 * saved from it and the threads it messaged. Read once for the tray's chip
 * and the Status panel's section, so the two list the same things. A lone
 * thread is named by its record's title when nothing else knows it, since the
 * chip then names it where a list's rows would each look theirs up. Null
 * while there are none; the same list while none changed.
 */
export function useLinkedItems(threadId: string | null, linked: readonly LinkedThread[]): LinkedItem[] | null {
  const ownId = threadId && threadId !== '__default__' ? threadId : null;
  const origin = useLiveThread(ownId)?.metadata?.origin;
  // A bot hands work off from its conversation: the thread it started names it.
  const bot = useConversationBot(origin?.type === 'agent' ? origin.id : null)?.name;
  const { data: saved } = useQuery({ ...automationsSavedFromQuery(ownId ?? ''), enabled: !!ownId });
  const items = useMemo(
    () => linkedItemsOf({ ownId, origin, linked, saved: saved ?? [], bot }),
    [ownId, origin, linked, saved, bot],
  );
  const lone = items.length === 1 && (items[0].kind === 'startedBy' || items[0].kind === 'messaged') && !items[0].title
    ? (items[0].kind === 'startedBy' ? items[0].threadId : items[0].row.threadId)
    : null;
  const { data: loneThread } = useQuery({ ...threadDetailQuery(lone ?? ''), enabled: !!lone });
  return useMemo(() => {
    if (items.length === 0) return null;
    const title = loneThread?.title;
    if (!title) return items;
    const [only] = items;
    return items.length === 1 && (only.kind === 'startedBy' || only.kind === 'messaged') ? [{ ...only, title }] : items;
  }, [items, loneThread]);
}
