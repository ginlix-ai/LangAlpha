import { useId, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { Button } from '@/components/ui/button';
import { toast } from '@/components/ui/use-toast';
import { answeredElsewhere, isSecretLimit, isSecretTaken, type CliApproval } from '@/api/cliApprovals';
import { apiErrorObject, apiErrorReason } from '@/api/errors';
import { useAnswerSecretRequest } from '@/hooks/useUserVault';
import { MAX_SECRET_VALUE_LENGTH } from '@/lib/secretNames';
import { SecretValueInput } from '@/pages/Plugins/components/secrets/SecretValueInput';
import { ApprovalFrame, type ShownApproval } from './ApprovalParts';

export interface SecretRequestDialogProps extends ShownApproval {
  approval: Extract<CliApproval, { action: 'secret_request' }>;
  onDecline: () => void;
  /** Saved here, or answered elsewhere: nothing is left to ask. */
  onAnswered: () => void;
}

/** What a refused save says: the full vault in the app's words, else why it failed. */
function saveFailure(t: TFunction, err: unknown): string {
  if (isSecretLimit(err)) {
    const max = apiErrorObject(err)?.max;
    return typeof max === 'number' ? t('vault:cliApproval.secretLimit', { max }) : t('vault:cliApproval.secretFailed');
  }
  const reason = apiErrorReason(err, t);
  return reason ? t('vault:errors.notSaved', { reason }) : t('vault:cliApproval.secretFailed');
}

/**
 * A value the agent asked the user to put in their vault: the request's words
 * as every approval has them, then the name it is kept under, what it is for,
 * and a masked field. Save writes it through the app, so the value goes
 * nowhere else: not to the command that asked, nor a query cache, nor the
 * URL. It lives in this dialog's state alone, which the host unmounts as it
 * closes, so the value goes with it.
 *
 * Whether it adds or replaces is what the request found when it was made, and
 * the save says which one the user saw: a secret saved under the name since
 * is refused, and the dialog then reads as a replacement, keeping the value.
 */
export default function SecretRequestDialog({ approval, onDecline, onAnswered, ...shown }: SecretRequestDialogProps) {
  const { t } = useTranslation();
  const id = useId();
  const inputRef = useRef<HTMLInputElement>(null);
  // Any close unmounts this dialog (the host keys it by request), which drops the value.
  const [value, setValue] = useState('');
  const [visible, setVisible] = useState(false);
  // The server found the name saved since the request was made.
  const [takenMeanwhile, setTakenMeanwhile] = useState(false);
  const answer = useAnswerSecretRequest();
  const { name } = approval.target;
  const replacing = approval.target.exists || takenMeanwhile;
  const shownApproval = takenMeanwhile ? { ...approval, target: { ...approval.target, exists: true } } : approval;
  const description = approval.details.description.trim();
  const empty = value.trim() === '';

  const save = () => {
    if (empty || answer.isPending) return;
    void answer.mutateAsync({ approvalId: approval.approval_id, value, replacing }).then(
      ({ delivered }) => {
        // Saved, but the request ended first: the agent won't pick it up on its own.
        if (delivered === false) toast({ description: t('vault:cliApproval.secretUndelivered') });
        onAnswered();
      },
      (err: unknown) => {
        if (isSecretTaken(err)) {
          // Said in the dialog, which now reads as a replacement: the next save replaces it.
          setTakenMeanwhile(true);
          return;
        }
        // Nothing was saved either way; a request that no longer waits closes
        // the dialog, so it says so, or the close would read as a save.
        const gone = answeredElsewhere(err);
        toast({ variant: 'destructive', description: gone ? t('vault:cliApproval.secretNotWaiting') : saveFailure(t, err) });
        if (gone) onAnswered();
      },
    );
  };

  return (
    // Focus goes to the field: the one thing this dialog asks for.
    <ApprovalFrame
      {...shown}
      approval={shownApproval}
      initialFocus={inputRef}
      onSubmit={save}
      actions={
        <>
          <Button
            type="button"
            variant="ghost"
            disabled={answer.isPending}
            onClick={onDecline}
            style={{ color: 'var(--color-text-primary)' }}
          >
            {t('cliApproval.decline')}
          </Button>
          <Button type="submit" variant="default" disabled={empty || answer.isPending}>
            {t('common.save')}
          </Button>
        </>
      }
    >
      <div className="flex flex-col gap-1.5">
        <label htmlFor={id} className="font-mono text-sm break-all" style={{ color: 'var(--color-text-primary)' }}>
          {name}
        </label>
        {description && (
          <p id={`${id}-description`} className="text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>
            {description}
          </p>
        )}
        <SecretValueInput
          id={id}
          ref={inputRef}
          value={value}
          onChange={setValue}
          visible={visible}
          onToggleVisible={() => setVisible((v) => !v)}
          placeholder={t('vault:cliApproval.secretPlaceholder')}
          maxLength={MAX_SECRET_VALUE_LENGTH}
          aria-describedby={description ? `${id}-description` : undefined}
          data-testid="cli-approval-secret-value"
          wrapperClassName="mt-1"
          className="w-full rounded-md bg-transparent px-3 py-2 pr-9 font-mono text-sm"
          style={{ color: 'var(--color-text-primary)', border: '1px solid var(--color-border-muted)' }}
        />
        {takenMeanwhile && (
          <p role="alert" className="text-sm" style={{ color: 'var(--color-warning)' }}>
            {t('vault:cliApproval.secretTakenMeanwhile', { name })}
          </p>
        )}
      </div>
    </ApprovalFrame>
  );
}
