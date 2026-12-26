/** Whether a quote stopped refreshing, decided once for every surface that warns about it. */
import type { QueryState } from '@tanstack/react-query';

/**
 * A quote this old has stopped refreshing: past two of the slowest poll (a
 * streamed stock's REST read, every minute, which a quiet name before the open
 * may get no tick between).
 */
export const OVERDUE_MS = 150_000;

/** What the query cache knows of a quote's refreshes. */
export type QuoteRefresh = Pick<QueryState, 'dataUpdatedAt' | 'errorUpdatedAt' | 'fetchStatus'>;

/**
 * Whether a read is in flight that polling was not already due to make, as when
 * a hidden tab comes back to an old quote. After a recent failure, or one on a
 * quote already overdue, it is only the next retry, and says nothing new.
 */
const isAwaited = ({ dataUpdatedAt, errorUpdatedAt, fetchStatus }: QuoteRefresh, now: number): boolean =>
  fetchStatus === 'fetching' && now - errorUpdatedAt > OVERDUE_MS && errorUpdatedAt - dataUpdatedAt <= OVERDUE_MS;

/**
 * A poll that answers and a tick both move `dataUpdatedAt`, whether or not the
 * price moved, so a closed market or a quiet name is never overdue.
 */
export const isOverdue = (refresh: QuoteRefresh, now: number): boolean =>
  now - refresh.dataUpdatedAt > OVERDUE_MS && !isAwaited(refresh, now);

/** When a quote on screen was last confirmed, once it is overdue; null while it is current. */
export const overdueSince = (refresh: QuoteRefresh | undefined, now: number): number | null =>
  refresh?.dataUpdatedAt && isOverdue(refresh, now) ? refresh.dataUpdatedAt : null;
