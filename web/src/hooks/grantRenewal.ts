import { isClientError, retryUnlessClientError } from '@/api/errors';
import { GRANT_RENEW_MARGIN_MS, MIN_RENEW_INTERVAL_MS, msUntilRenewal } from '@/lib/expiry';

/** What a query says of the grant it holds. */
type Held = { state: { data?: { expires_in: number }; dataUpdatedAt: number; error: Error | null } };

/**
 * How long a grant no view holds is kept for one that opens again. Nothing
 * renews it meanwhile, and one in use always has the margin left, so a view
 * that opens again never loads under a grant that ran out.
 */
const GRANT_GC_MS = GRANT_RENEW_MARGIN_MS / 2;

/** How a query that holds a serve grant keeps it live for as long as a frame loads under it. */
export const grantRenewal = {
  // React Query counts staleTime from the fetch, so it is the span from that
  // fetch to the renewal deadline. Measured from now, it would shrink as it is
  // read, and a focus halfway through the grant would re-mint it.
  staleTime: ({ state }: Held) =>
    msUntilRenewal(state.data?.expires_in, state.dataUpdatedAt, GRANT_RENEW_MARGIN_MS, state.dataUpdatedAt),
  // The interval is not a retry: after a 4xx it stops, and only the viewer's
  // own Retry asks again.
  refetchInterval: ({ state }: Held) =>
    isClientError(state.error)
      ? (false as const)
      : Math.max(msUntilRenewal(state.data?.expires_in, state.dataUpdatedAt, GRANT_RENEW_MARGIN_MS), MIN_RENEW_INTERVAL_MS),
  gcTime: GRANT_GC_MS,
  retry: retryUnlessClientError,
};
