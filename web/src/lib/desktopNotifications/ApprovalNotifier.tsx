/**
 * A desktop notification for each request the agent made from a command that
 * waits on the user, taken down once it is answered, runs out, or the page
 * goes. The main window asks the question itself; this only reaches a user
 * who is not looking at it.
 */
import type { TFunction } from 'i18next';
import type { CliApproval } from '@/api/cliApprovals';
import { approvalTitle, requestSentenceText } from '@/lib/cliApprovals/copy';
import { usePendingCliApprovals } from '@/hooks/useCliApprovals';
import type { DesktopNotification } from '@/lib/desktop';
import { threadPath } from './notifications';
import { usePostedNotifications } from './usePostedNotifications';

/** Apart from the thread notices, which are keyed by thread id. */
const approvalNotificationId = (approvalId: string): string => `cli-approval:${approvalId}`;

/**
 * Posted as `needs_input`: a question to answer, not news to read, so the
 * shell gives it no "Mark as read" and the user's setting for questions
 * governs it. A click opens the thread that asked, or the app.
 */
function toApprovalNotification(t: TFunction, a: CliApproval): DesktopNotification {
  return {
    id: approvalNotificationId(a.approval_id),
    kind: 'needs_input',
    title: approvalTitle(t, a),
    body: requestSentenceText(t, a),
    path: a.requester.thread_id ? threadPath(a.requester.thread_id) : '/',
  };
}

export function ApprovalNotifier(): null {
  usePostedNotifications(usePendingCliApprovals(), toApprovalNotification);
  return null;
}
