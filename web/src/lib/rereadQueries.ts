import type { QueryClient, QueryKey } from '@tanstack/react-query';

/**
 * Invalidates what a write changed, first dropping a read already under way.
 * React Query joins a query's first read instead of restarting it, so an answer
 * from before the write would otherwise land as fresh.
 */
export function rereadQueries(queryClient: QueryClient, queryKey: QueryKey): void {
  void queryClient.cancelQueries({ queryKey });
  void queryClient.invalidateQueries({ queryKey });
}
