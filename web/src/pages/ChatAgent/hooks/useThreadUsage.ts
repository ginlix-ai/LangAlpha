import { useQuery } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { isClientError } from '@/api/errors';
import { getThreadUsage } from '../utils/api';
import { isValidUuid } from '../utils/uuid';

/**
 * What the thread has used over its finished runs and what it cost. The rows
 * are written as a run settles, so a read taken during one is a turn behind:
 * the turn's end rereads it (`useThreadModel`), wherever the composer is, and
 * so does opening its popover, for a charge that settled after the turn.
 * Not on window focus: every cached chat view holds this query, and a long
 * thread's read is not cheap.
 */
export function useThreadUsage(threadId: string | null | undefined) {
  const thread = isValidUuid(threadId) ? threadId : null;
  return useQuery({
    queryKey: queryKeys.threads.usage(thread ?? ''),
    queryFn: () => getThreadUsage(thread as string),
    enabled: thread !== null,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
    // One more try for a dropped request; a refusal would say the same again.
    retry: (failures, error) => failures < 1 && !isClientError(error),
  });
}
