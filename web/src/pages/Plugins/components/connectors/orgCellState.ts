import type { OrgConnector } from '@/pages/ChatAgent/utils/api';

/** What one organization connector's cell says, from the member's side. */
export type OrgCellState = 'sign_in' | 'sign_in_again' | 'not_answering' | 'ready';

/** A member's sign-in first, since nothing works without it; then whether the
 *  connector answered its last listing. */
export function orgCellState(c: OrgConnector): OrgCellState {
  if (c.auth === 'member') {
    if (c.connection_status === null) return 'sign_in';
    if (c.connection_status !== 'connected') return 'sign_in_again';
  }
  return c.discovery === 'error' ? 'not_answering' : 'ready';
}

/**
 * Whether something that worked has stopped: a sign-in that lapsed, a server
 * that did not answer. A connector the member never signed in to is an offer,
 * not a problem, so it keeps its button and lights nothing: counted, every
 * member would carry a dot for each one they have no use for.
 */
export function orgConnectorNeedsUser(c: OrgConnector): boolean {
  const state = orgCellState(c);
  return state === 'sign_in_again' || state === 'not_answering';
}
