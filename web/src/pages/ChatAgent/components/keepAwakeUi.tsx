/**
 * Whether a Mac stays awake on power, as every surface that offers the choice
 * draws it: the question while it was never answered, a switch after.
 */
import { useId } from 'react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';

import { useSetKeepAwake } from '../hooks/useKeepAwake';
import { ToggleRow } from './computerParts';
import { keepAwakeChoice, offersKeepAwake } from './keepAwake';

/** The two answers, with the same weight: this is the person's call, not a default to confirm. */
export function KeepAwakeAnswers({ answer, busy = false, size, className }: {
  answer: (keepAwake: boolean) => void;
  busy?: boolean;
  size?: 'sm';
  className?: string;
}) {
  const { t } = useTranslation();
  return (
    <div className={cn('flex flex-wrap gap-2', className)}>
      <Button type="button" size={size} variant="outline" disabled={busy} onClick={() => answer(false)}>
        {t('computer.keepAwake.no', 'Let it sleep')}
      </Button>
      <Button type="button" size={size} variant="outline" disabled={busy} onClick={() => answer(true)}>
        {t('computer.keepAwake.yes', 'Keep awake')}
      </Button>
    </div>
  );
}

function KeepAwakeAsk({ questionId, answer, busy, className }: {
  questionId: string;
  answer: (keepAwake: boolean) => void;
  busy: boolean;
  className?: string;
}) {
  const { t } = useTranslation();
  return (
    <div role="group" aria-labelledby={questionId} className={cn('flex flex-col gap-1.5', className)} data-testid="keep-awake-question">
      <p id={questionId} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
        {t('computer.keepAwake.question', "Keep this Mac awake while it's plugged in, so the agent can reach it?")}
      </p>
      <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('computer.keepAwake.questionHint')}
      </p>
      <KeepAwakeAnswers answer={answer} busy={busy} size="sm" className="mt-1" />
    </div>
  );
}

/**
 * The choice in a Mac's details: a switch once the person has answered, and
 * the question itself while they never have, since a switch drawn off would
 * answer it for them.
 */
export function KeepAwakeSetting({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  const mutation = useSetKeepAwake();
  const questionId = useId();
  const hintId = useId();
  if (!offersKeepAwake(computer)) return null;
  const choice = keepAwakeChoice(computer);
  const busy = mutation.isPending || computer.status === 'deleted';
  const save = (keepAwake: boolean) => mutation.mutate({ computerId: computer.computer_id, keepAwake });
  return (
    <div className="mt-4">
      {choice === null ? (
        <KeepAwakeAsk questionId={questionId} answer={save} busy={busy} />
      ) : (
        <>
          <dl className="computer-card-spec mt-0">
            <ToggleRow
              label={t('computer.keepAwake.label', 'Keep awake on power')}
              checked={choice}
              onChange={() => save(!choice)}
              disabled={busy}
              describedBy={hintId}
            />
          </dl>
          <p id={hintId} className="mt-1.5 text-[12px]" style={{ color: 'var(--color-text-secondary)' }}>
            {choice
              ? t('computer.keepAwake.onHint', { name: computer.name })
              : t('computer.keepAwake.offHint', { name: computer.name })}
          </p>
        </>
      )}
    </div>
  );
}
