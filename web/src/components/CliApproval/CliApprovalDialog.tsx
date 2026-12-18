import { lazy, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import type { CliApproval } from '@/api/cliApprovals';
import { AUTO_APPROVE, useApproveAlways } from '@/hooks/useAutoApprove';
import { withCopy } from '@/i18n';
import { catalogDiff, VARIANT, variant } from '@/lib/cliApprovals/copy';
import { ApprovalFrame, type ShownApproval } from './ApprovalParts';
import { CatalogDiff } from './CatalogDiff';

// Its list of names speaks the vault's words, the same list the Secrets page's
// import shows: off this chunk, which most requests load alone. It suspends to
// the host's boundary, so the dialog opens whole.
const SecretImportBody = lazy(withCopy(() => import('./SecretImportBody'), ['vault']));

export interface CliApprovalDialogProps extends ShownApproval {
  approval: CliApproval;
  onAnswer: (approve: boolean) => void;
}

/**
 * One request the agent made from a command, answered with Approve or Decline,
 * put to the user wherever they are in the app. Approve takes the destructive
 * style for anything that deletes or removes; a workspace to create offers
 * "Always allow", as the Chief of Staff's own card does. A request that hands
 * the agent work shows the start of the message or prompt it would send; a
 * `.env` import, the file and the names it writes; a catalog publish or
 * make-live, what changes in each file.
 */
export default function CliApprovalDialog({ approval, onAnswer, ...shown }: CliApprovalDialogProps) {
  const { t } = useTranslation();
  const declineRef = useRef<HTMLButtonElement>(null);
  const { approveAlways, saving } = useApproveAlways(AUTO_APPROVE.workspaceCreation);
  const v = variant(approval);
  const { approveKey, destructive } = VARIANT[v];
  const diff = catalogDiff(approval);

  return (
    // It opens unasked, so focus lands on Decline, never on the action.
    <ApprovalFrame
      {...shown}
      approval={approval}
      initialFocus={declineRef}
      actions={
        <>
          <Button
            type="button"
            variant="ghost"
            ref={declineRef}
            disabled={saving}
            onClick={() => onAnswer(false)}
            style={{ color: 'var(--color-text-primary)' }}
          >
            {t('cliApproval.decline')}
          </Button>
          {v === 'workspaceCreate' && (
            <Button
              type="button"
              variant="outline"
              disabled={saving}
              title={t('cliApproval.alwaysApproveHint')}
              onClick={() => approveAlways(() => onAnswer(true))}
            >
              {t('cliApproval.alwaysApprove')}
            </Button>
          )}
          <Button
            type="button"
            variant={destructive ? 'destructive' : 'default'}
            disabled={saving}
            onClick={() => onAnswer(true)}
          >
            {t(approveKey)}
          </Button>
        </>
      }
    >
      {approval.action === 'secret_import' && <SecretImportBody approval={approval} />}
      {diff && <CatalogDiff files={diff} />}
    </ApprovalFrame>
  );
}
