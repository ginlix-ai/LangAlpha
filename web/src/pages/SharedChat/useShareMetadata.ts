import { useQuery } from '@tanstack/react-query';
import { apiErrorObject, apiErrorStatus, retryUnlessClientError } from '@/api/errors';
import { useAuth } from '@/contexts/AuthContext';
import { GRANT_RENEW_MARGIN_MS, MIN_RENEW_INTERVAL_MS, msUntilRenewal } from '@/lib/expiry';
import { queryKeys } from '@/lib/queryKeys';
import { getSharedMetadata, type ShareMetadata } from './api';

/** An app's signed URL lasts an hour; swapping it reloads the running app, so only near the end. */
const APP_URL_MARGIN_MS = 5 * 60_000;

/** How long until the page's credential is due for renewal, or null for a link that has none. */
function renewalDelay({ data, dataUpdatedAt }: { data?: ShareMetadata; dataUpdatedAt: number }): number | null {
  if (data?.kind === 'app') return msUntilRenewal(data.expires_in, dataUpdatedAt, APP_URL_MARGIN_MS);
  if (data?.kind === 'file') return msUntilRenewal(data.expires_in, dataUpdatedAt, GRANT_RENEW_MARGIN_MS);
  // A member's grant on a thread link; a link open to anyone carries none.
  if (data?.kind === 'thread' && data.grant && data.expires_in != null) {
    return msUntilRenewal(data.expires_in, dataUpdatedAt, GRANT_RENEW_MARGIN_MS);
  }
  return null;
}

/**
 * A visitor's link is read again whenever its tab comes back, once the last
 * read is a minute old: an Update since moves the view to the new version,
 * and a link stopped since takes the page away. Neither reloads the version
 * on screen otherwise, since the view keeps its frame across a new grant.
 */
function followsLink(data?: ShareMetadata): boolean {
  return data?.kind === 'file' && data.access === 'public';
}

/**
 * What a share code opens, kept current: read again before its grant lapses
 * and as `followsLink` says. The read waits for the session, because the
 * owner of a private link is only told apart from a visitor by the bearer.
 *
 * `refused` is why it shows nothing: a link that does not open (`gone`), or
 * only to members, asked for signed out. A failed refetch otherwise keeps the
 * last answer, and what it drew keeps working until that answer's own
 * credential lapses; a visitor's link answering 404 is a stop, not a failure,
 * since its files already refuse the grant on screen.
 */
export function useShareMetadata(code: string, { asVisitor = false, path = null }: { asVisitor?: boolean; path?: string | null } = {}) {
  const { isInitialized, userId } = useAuth();
  const query = useQuery({
    // The answer depends on who asks. A sign-in that reaches this tab from the
    // OAuth popup or another tab keeps the page mounted, so without the viewer
    // in the key a signed-out 404 would stay on screen with its Sign in gone.
    queryKey: queryKeys.share.metadata(code, userId, asVisitor, path),
    queryFn: () => getSharedMetadata(code, { asVisitor, path }),
    enabled: !!code && isInitialized,
    staleTime: 60_000,
    refetchInterval: (q) => {
      const delay = renewalDelay(q.state);
      return delay === null ? false : Math.max(delay, MIN_RENEW_INTERVAL_MS);
    },
    // The interval sleeps with a hidden tab, so one that comes back past its
    // renewal asks at once rather than on the next tick. Any earlier read
    // would mint a new grant and reload the page the owner is reading.
    refetchOnWindowFocus: (q) => followsLink(q.state.data) || renewalDelay(q.state) === 0,
    refetchOnReconnect: (q) => followsLink(q.state.data) || renewalDelay(q.state) === 0,
    retry: retryUnlessClientError,
  });
  const status = query.isError ? apiErrorStatus(query.error) : null;
  const stopped = status === 404 ? 'gone' as const
    : status === 401 && apiErrorObject(query.error)?.type === 'members_only' ? 'membersOnly' as const
    : null;
  const refused = stopped && (!query.data || followsLink(query.data)) ? stopped : null;
  return {
    data: refused ? undefined : query.data,
    refused,
    /** The read failed otherwise, with nothing kept to show. */
    failed: query.isError && !refused && !query.data,
    refetch: () => void query.refetch({ cancelRefetch: false }),
  };
}
