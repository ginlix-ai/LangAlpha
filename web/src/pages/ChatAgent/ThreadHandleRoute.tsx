/**
 * A thread's route by its handle (`/chat/t/launch-plan-4821`), as an agent
 * links a thread it knows by its handle. The chat page draws this in place of
 * a thread while the handle is read, through the by-handle read the handle
 * links share, keeping its open chats mounted; the route then shows the
 * thread under its id, so nothing in the page ever reads a handle where a
 * thread id goes. A handle that names no thread the person reaches leaves as
 * an unknown id does, for the chat.
 */
import { useEffect } from 'react';
import { useLocation, useNavigate, useParams } from 'react-router';
import PageLoading from '@/components/PageLoading/PageLoading';
import { useThreadHandleLookup } from './hooks/useThreadHandles';
import { threadPath } from './utils/chatRoutes';

export function ThreadHandleRoute({ handle }: { handle: string }) {
  const { taskId } = useParams<{ taskId?: string }>();
  const navigate = useNavigate();
  const location = useLocation();
  const { hit, missing, failed } = useThreadHandleLookup(handle);

  useEffect(() => {
    const state = location.state as { fromThreadId?: string } | null;
    const place = location.search || location.hash || taskId;
    if (hit && hit.thread_id === state?.fromThreadId && !place && location.key !== 'default') {
      // A link in a thread to that same thread, clicked before its handle
      // was read, pushed this entry from it: going back to it leaves one
      // entry, where a replace would leave two and Back would seem to fail.
      navigate(-1);
    } else if (hit) {
      // The thread's workspace rides along, so the route asks nothing more.
      navigate(
        { pathname: threadPath(hit.thread_id, taskId), search: location.search, hash: location.hash },
        { replace: true, state: { ...(location.state as object | null), workspaceId: hit.workspace_id } },
      );
    } else if (missing || failed) {
      navigate('/chat', { replace: true });
    }
  }, [hit, missing, failed]); // eslint-disable-line react-hooks/exhaustive-deps

  return <PageLoading variant="pane" />;
}
