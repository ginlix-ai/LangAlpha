import { useQuery } from '@tanstack/react-query';
import { getSubscriptionUsage, subscriptionKey, type SubscriptionProvider } from '@/api/oauth';
import { queryKeys } from '@/lib/queryKeys';
import { useOAuthStatus } from './useConfiguredProviders';

/** How much of a sign-in's plan is used, read again as a surface that shows
 *  it opens. A read that fails keeps the last one, whose age the meter tells. */
export function useSubscriptionUsage(provider: SubscriptionProvider) {
  const { data: status, isPending } = useOAuthStatus(provider);
  const accountId = status?.account_id ?? null;
  const computer = status?.computer_id;
  const codex = status?.relay_method === 'codex';
  const scope = computer ? JSON.stringify([computer, status?.relay_method, accountId]) : accountId;
  const usageQuery = useQuery({
    queryKey: queryKeys.oauth.usage(subscriptionKey(provider), scope),
    queryFn: async () => {
      const usage = await getSubscriptionUsage(provider);
      // The server answers for the account connected now, which a status read
      // before a reconnect does not name yet.
      if (usage && accountId !== null && usage.account_id !== accountId) throw new Error('usage of another account');
      return usage;
    },
    enabled: !isPending && (!computer || codex) && status?.state !== 'disconnected',
    // As long as the server serves one answer (`subscription_usage.FRESH_S`).
    staleTime: 30_000,
    retry: false,
  });
  return computer && !codex ? { ...usageQuery, data: null } : usageQuery;
}
