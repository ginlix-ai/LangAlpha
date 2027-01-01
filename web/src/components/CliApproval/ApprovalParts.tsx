import type { ReactNode, RefObject } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { Link } from 'react-router';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import type { CliApproval } from '@/api/cliApprovals';
import {
  approvalNotes,
  approvalPreview,
  approvalTitle,
  catalogDiff,
  requestSentence,
  VARIANT,
  variant,
} from '@/lib/cliApprovals/copy';
import { formatCountdown } from '@/lib/elapsed';
import { threadPath } from '@/lib/desktopNotifications/notifications';
import { cn } from '@/lib/utils';

/** What the host hands every request's dialog, however it is answered. */
export interface ShownApproval {
  /** How many more wait behind this one. */
  more: number;
  /** The clock the countdown reads, from the host's own tick. */
  now: number;
  /** Closed without an answer: it waits, unshown here, until it runs out. */
  onDismiss: () => void;
}

/**
 * What every request's dialog shares, whichever way it is answered: the
 * question, who asked and from which thread, and the text the request
 * carries; then the answer's own body, what else the answer settles, and the
 * countdown beside the answer's buttons.
 */
export function ApprovalFrame({
  approval,
  more,
  now,
  initialFocus,
  onDismiss,
  onSubmit,
  actions,
  children,
}: ShownApproval & {
  approval: CliApproval;
  /** Where focus lands as it opens, since it opens unasked. */
  initialFocus: RefObject<HTMLElement | null>;
  /** What a submit button, or Enter in a field, does. */
  onSubmit?: () => void;
  /** The answer's buttons. */
  actions: ReactNode;
  /** The answer's own body, between the request's words and its notes. */
  children?: ReactNode;
}) {
  const { t } = useTranslation();
  const { icon: Icon } = VARIANT[variant(approval)];
  const sentence = requestSentence(t, approval);
  const preview = approvalPreview(approval);
  const { thread_id: threadId, workspace_id: workspaceId } = approval.requester;

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onDismiss(); }}>
      <DialogContent
        data-cli-approval={approval.approval_id}
        className={cn(
          'border',
          // A diff reads in lines, so it gets the width a skill file's lines need.
          catalogDiff(approval) ? 'sm:max-w-2xl' : approval.action === 'workspace_create' ? 'sm:max-w-lg' : 'sm:max-w-md',
        )}
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-elevated))',
          borderColor: 'var(--color-shell-edge, var(--color-border-elevated))',
        }}
        onOpenAutoFocus={(e) => {
          e.preventDefault();
          initialFocus.current?.focus();
        }}
      >
        <DialogHeader className="gap-2 space-y-0 text-left sm:text-left">
          <div className="flex items-start gap-3 pr-6">
            <span
              aria-hidden
              className="mt-[-2px] flex h-7 w-7 shrink-0 items-center justify-center rounded-md"
              style={{ backgroundColor: 'var(--color-bg-subtle)', color: 'var(--color-text-secondary)' }}
            >
              <Icon className="h-4 w-4" />
            </span>
            <DialogTitle className="title-font min-w-0 text-base leading-snug break-words" style={{ color: 'var(--color-text-primary)' }}>
              {approvalTitle(t, approval)}
            </DialogTitle>
          </div>
          <DialogDescription className="leading-relaxed break-words" style={{ color: 'var(--color-text-secondary)' }}>
            <Trans
              i18nKey={sentence.key}
              values={sentence.values}
              // The sentence carries a <thread> tag only when the requester has a thread id.
              components={
                threadId
                  ? {
                      thread: (
                        <Link
                          to={threadPath(threadId)}
                          state={workspaceId ? { workspaceId } : undefined}
                          className="font-medium text-(--color-text-primary) underline decoration-(--color-border-strong) underline-offset-2 hover:decoration-current"
                        />
                      ),
                    }
                  : undefined
              }
            />
          </DialogDescription>
        </DialogHeader>

        {preview && (
          <blockquote
            data-testid="cli-approval-preview"
            className="max-h-40 overflow-y-auto rounded-lg px-4 py-3 text-sm whitespace-pre-wrap break-words"
            style={{ border: '1px solid var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}
          >
            {preview}
          </blockquote>
        )}

        <form
          className="grid gap-4 *:min-w-0"
          onSubmit={(e) => {
            e.preventDefault();
            onSubmit?.();
          }}
        >
          {children}
          <Notes approval={approval} />
          <Footer approval={approval} more={more} now={now}>
            {actions}
          </Footer>
        </form>
      </DialogContent>
    </Dialog>
  );
}

/** What else the answer settles, one line each; nothing when there is none. */
function Notes({ approval }: { approval: CliApproval }) {
  const { t } = useTranslation();
  const notes = approvalNotes(t, approval);
  if (notes.length === 0) return null;
  return (
    <ul className="space-y-1 text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
      {notes.map((note) => <li key={note}>{note}</li>)}
    </ul>
  );
}

/** The countdown and the queue behind it, beside the answer's buttons. */
function Footer({
  approval,
  more,
  now,
  children,
}: {
  approval: CliApproval;
  /** How many more wait behind this one. */
  more: number;
  now: number;
  children: ReactNode;
}) {
  const { t } = useTranslation();
  const left = Date.parse(approval.expires_at) - now;
  return (
    <div className="flex flex-col-reverse gap-3 sm:flex-row sm:flex-wrap sm:items-center">
      <p className="text-xs tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>
        <span className="whitespace-nowrap" data-testid="cli-approval-expiry">{t('cliApproval.expiresIn', { time: formatCountdown(left) })}</span>
        {more > 0 && (
          <>
            <span aria-hidden> · </span>
            <span data-testid="cli-approval-more">{t('cliApproval.more', { count: more })}</span>
          </>
        )}
      </p>
      <DialogFooter className="flex-wrap whitespace-nowrap sm:ml-auto">{children}</DialogFooter>
    </div>
  );
}
