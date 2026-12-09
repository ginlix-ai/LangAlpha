/**
 * The panel's own reads, apart from any section's: the recent threads the
 * agent section names, and the refresh when the panel opens. The window stays
 * alive hidden for as long as the app runs, so each read runs only while the
 * panel is on screen.
 */
import { useEffect, useRef } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { recentThreadsQuery } from '@/pages/ChatAgent/utils/threadQueries';

/** Recent threads read for their titles; the run states come from the user feed. */
export const AGENT_THREAD_LIMIT = 30;

/**
 * Opening the panel refreshes what it shows, however fresh the cache thinks
 * it is: it was closed, so its numbers are as old as the last open. Not
 * `refetchOnWindowFocus`: the panel opens without taking focus.
 */
export function useRefetchOnOpen(active: boolean): void {
  const queryClient = useQueryClient();
  const wasActive = useRef(active);
  useEffect(() => {
    // Runs after the sections' own effects, so their queries are enabled by now.
    if (active && !wasActive.current) void queryClient.refetchQueries({ type: 'active' }, { cancelRefetch: false });
    wasActive.current = active;
  }, [active, queryClient]);
}

export function useRecentThreadsGlance(active: boolean) {
  const { data, isSuccess: loaded } = useQuery({ ...recentThreadsQuery(AGENT_THREAD_LIMIT), enabled: active });
  return { threads: data?.threads ?? [], loaded };
}
