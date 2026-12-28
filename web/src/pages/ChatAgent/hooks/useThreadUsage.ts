import { useQuery } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { isClientError } from '@/api/errors';
import { getBotUsage, getThreadUsage, type BotUsage, type ThreadUsage } from '../utils/api';
import { isValidUuid } from '../utils/uuid';

/**
 * What the thread has used over its finished runs and what it cost. The rows
 * are written as a run settles, so a read taken during one is a turn behind:
 * the turn's end rereads it (`useThreadModel`), wherever the composer is, and
 * so does opening its popover, for a charge that settled after the turn.
 * Not on window focus, nor in a chat view kept off screen (`active`), which
 * catches up once it is shown: a long thread's read is not cheap. With `botId`,
 * whose own conversation the thread is, it is what the bot has used, the
 * threads it handed work to as well, and the feed rereads it as any turn settles.
 */
export function useThreadUsage(threadId: string | null | undefined, { botId = null, active = true }: { botId?: string | null; active?: boolean } = {}) {
  const thread = isValidUuid(threadId) ? threadId : null;
  return useQuery<ThreadUsage | BotUsage>({
    queryKey: botId ? queryKeys.threads.botUsage(botId) : queryKeys.threads.usage(thread ?? ''),
    queryFn: () => (botId ? getBotUsage(botId) : getThreadUsage(thread as string)),
    enabled: active && thread !== null,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
    // One more try for a dropped request; a refusal would say the same again.
    retry: (failures, error) => failures < 1 && !isClientError(error),
  });
}
