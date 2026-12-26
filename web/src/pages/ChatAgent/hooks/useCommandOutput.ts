import { keepPreviousData, skipToken, useQuery } from '@tanstack/react-query';
import { apiErrorStatus } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import type { CommandOutput, CommandOutputSource } from '@/types/commands';
import { fetchCommandOutput } from '../utils/api';
import { isValidUuid } from '../utils/uuid';

/** How often an open call asks for what its command has printed: each ask runs a command on the computer. */
const OUTPUT_TICK_MS = 1_500;

/**
 * What a command has printed, read while a call that shows it is open:
 * again and again while it runs, then once more when it ends, for its last
 * lines. `source` null reads nothing. A server without the read answers 404,
 * and is not asked again.
 */
export function useCommandOutput(
  threadId: string | null,
  source: CommandOutputSource | null,
  { running, active }: { running: boolean; active: boolean },
) {
  const thread = isValidUuid(threadId) ? threadId : null;
  const key = queryKeys.threads.commandOutput(thread ?? '', source, running);
  return useQuery({
    queryKey: key,
    queryFn: thread && source
      ? async ({ client }): Promise<CommandOutput> => {
        const read = await fetchCommandOutput(thread, source);
        // The command ended and its result is on its way: hold what it printed until that lands.
        const shown = client.getQueryData<CommandOutput>(key);
        return !read.running && !read.output && shown?.output ? { ...shown, running: false } : read;
      }
      : skipToken,
    enabled: active,
    staleTime: 0,
    retry: false,
    placeholderData: keepPreviousData,
    refetchInterval: (query) => (running && apiErrorStatus(query.state.error) !== 404 ? OUTPUT_TICK_MS : false),
  });
}
