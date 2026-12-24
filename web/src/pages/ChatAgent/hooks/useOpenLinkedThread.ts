import { useNavigate } from 'react-router';
import { useRouteLeaveGuard } from '../contexts/RouteLeaveGuardContext';
import { useLinkActions, type LinkedPlace } from '../contexts/LinkActionsContext';
import { threadPath } from '../utils/chatRoutes';

/** The newest linked open of any kind, as a ticket. An open that waits on a
 *  read first (a sent message's Open) takes one before it and goes only if
 *  it is still the newest, so a later click on any thread link wins. Read
 *  only in a click and its continuation, never in render. */
const opens = { latest: 0 };
export function takeOpenTicket(): number {
  return ++opens.latest;
}
export function isLatestOpen(ticket: number): boolean {
  return ticket === opens.latest;
}

/**
 * Opens another of the user's threads: a message's sender or recipient, or a
 * thread a link names. In a chat it leaves through the chat's own exit, linked
 * back to it (`LinkActions.openThread`); elsewhere it goes to the page past
 * the leave guard. The workspace rides along when the caller knows it;
 * otherwise the route looks it up. `focusTurn` opens the thread at that turn
 * (`LocationState.focusTurn`), tinted as a search hit is. `place` is the
 * link's own query and fragment, kept on the opened route.
 */
export function useOpenLinkedThread(): (
  threadId: string,
  workspaceId?: string | null,
  focusTurn?: number,
  place?: LinkedPlace,
) => void {
  const { openThread } = useLinkActions();
  const navigate = useNavigate();
  const guardLeave = useRouteLeaveGuard();
  return (threadId, workspaceId, focusTurn, place) => {
    takeOpenTicket();
    if (openThread) {
      // A plain open passes no turn at all, so handlers see the call they expect.
      if (place) openThread(threadId, workspaceId, focusTurn, place);
      else if (focusTurn === undefined) openThread(threadId, workspaceId);
      else openThread(threadId, workspaceId, focusTurn);
      return;
    }
    const state = { ...(workspaceId ? { workspaceId } : {}), ...(focusTurn !== undefined ? { focusTurn } : {}) };
    guardLeave(() => navigate(threadPath(threadId) + (place?.search ?? '') + (place?.hash ?? ''), Object.keys(state).length ? { state } : undefined));
  };
}
