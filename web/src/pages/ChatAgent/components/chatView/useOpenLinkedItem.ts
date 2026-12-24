import { useNavigate } from 'react-router';
import { useRouteLeaveGuard } from '../../contexts/RouteLeaveGuardContext';
import { useOpenLinkedThread } from '../../hooks/useOpenLinkedThread';
import type { LinkedItem } from './linkedThreads';

/** What opens a link: a thread through the chat's own exit, an automation on its page, each past the leave guard. */
export function useOpenLinkedItem(): (item: LinkedItem) => void {
  const openThread = useOpenLinkedThread();
  const navigate = useNavigate();
  const guardLeave = useRouteLeaveGuard();
  return (item) => {
    switch (item.kind) {
      case 'startedBy': return openThread(item.threadId, null);
      case 'messaged': return openThread(item.row.threadId, item.row.workspaceId);
      case 'startedByAutomation':
      case 'reports':
        return guardLeave(() => navigate(`/automations?id=${encodeURIComponent(item.automationId)}`));
    }
  };
}
