import { matchPath, useLocation } from 'react-router';
import { useQuery } from '@tanstack/react-query';
import { threadDetailQuery } from '@/pages/ChatAgent/utils/threadQueries';
import { isValidUuid } from '@/pages/ChatAgent/utils/uuid';
import { isThreadHandle } from '@/pages/ChatAgent/utils/threadHandleShape';

interface ChatRouteState {
  workspaceId?: string;
  [key: string]: unknown;
}

/**
 * Current chat workspace/thread derived from the URL, for the app-shell
 * sidebar (mounted outside ChatAgent's route element, so useParams can't see
 * the chat params). Mirrors ChatAgent's resolution order: URL workspace >
 * route state > thread-detail lookup; the lookup shares ChatAgent's query key,
 * so at most one of the two ever fetches.
 */
export function useChatRoute(): {
  currentWorkspaceId: string | null;
  currentThreadId: string | null;
  /** A thread is open whose workspace is still being looked up: null above means "not yet", not "none". */
  resolvingWorkspace: boolean;
} {
  const location = useLocation();
  const state = location.state as ChatRouteState | null;

  const threadMatch = matchPath('/chat/t/:threadId/:taskId', location.pathname)
    || matchPath('/chat/t/:threadId', location.pathname);
  // A thread named by its handle is no thread yet: the chat's route shows it
  // under its id at once (ThreadHandleRoute), and the sidebar follows then.
  const threadParam = threadMatch?.params.threadId || null;
  const threadId = threadParam && !isThreadHandle(threadParam) ? threadParam : null;

  const wsMatch = !threadMatch ? matchPath('/chat/:workspaceId', location.pathname) : null;
  const urlWorkspaceId = wsMatch && isValidUuid(wsMatch.params.workspaceId) ? wsMatch.params.workspaceId! : null;
  const stateWorkspaceId = state?.workspaceId && isValidUuid(state.workspaceId) ? state.workspaceId : null;

  const needsLookup = !!threadId && threadId !== '__default__' && !urlWorkspaceId && !stateWorkspaceId;
  const { data: threadDetail, isPending } = useQuery({
    ...threadDetailQuery(threadId!),
    enabled: needsLookup,
  });
  const lookedUpWorkspaceId = (threadDetail as { workspace_id?: string } | undefined)?.workspace_id || null;

  return {
    currentThreadId: threadId,
    currentWorkspaceId: urlWorkspaceId ?? stateWorkspaceId ?? (needsLookup ? lookedUpWorkspaceId : null),
    resolvingWorkspace: needsLookup && isPending,
  };
}
