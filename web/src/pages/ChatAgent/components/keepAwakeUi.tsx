/**
 * Whether a Mac stays awake on power, as every surface that offers the choice
 * draws it: the question right after pairing, and in the details the
 * question while it was never answered, a switch after.
 */
import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';

import { useComputer } from '../hooks/useComputers';
import { useSetKeepAwake } from '../hooks/useMachineChoice';
import { ownConnection, type KeepAwake } from '../utils/computerStatus';
import { ToggleRow } from './computerParts';

type Translate = ReturnType<typeof useTranslation>['t'];

function keepAwakeOf(computer: Computer): KeepAwake {
  return ownConnection(computer)?.keepAwake ?? 'unoffered';
}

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

/**
 * The question and what it means, as every place that asks it words them;
 * `later` says the answer can change in the details, where it is asked
 * anywhere but there.
 */
export function keepAwakeAsking(t: Translate, later: boolean): { question: string; hint: string } {
  const hint = t('computer.keepAwake.questionHint');
  return {
    question: t('computer.keepAwake.question', "Keep this Mac awake while it's plugged in, so the agent can reach it?"),
    hint: later ? `${hint} ${t('computer.keepAwake.changeLater')}` : hint,
  };
}

/**
 * Asked once, right after a Mac is paired: neither answer is picked for the
 * person, and the answer stays a setting in the computer's details. Once
 * answered here it says what it means rather than vanishing.
 */
export function KeepAwakeQuestion({ computer, className }: { computer: Computer; className?: string }) {
  const { t } = useTranslation();
  const questionId = useId();
  // The live row, so an answer saved elsewhere shows here too.
  const live = useComputer(computer.computer_id).data ?? computer;
  const mutation = useSetKeepAwake();
  // Held so a refusal, which puts the row back to unasked, asks again.
  const [answered, setAnswered] = useState(false);
  const state = keepAwakeOf(live);
  if (answered && (state === 'on' || state === 'off')) {
    return (
      <p role="status" className={cn('text-xs', className)} style={{ color: 'var(--color-text-secondary)' }}>
        {state === 'on'
          ? t('computer.keepAwake.onHint', { name: live.name })
          : t('computer.keepAwake.offHint', { name: live.name })}
      </p>
    );
  }
  if (state !== 'unasked') return null;
  const answer = (keepAwake: boolean) => {
    setAnswered(true);
    mutation.mutate({ computerId: live.computer_id, on: keepAwake });
  };
  return <KeepAwakeAsk questionId={questionId} answer={answer} busy={mutation.isPending} className={className} later />;
}

function KeepAwakeAsk({ questionId, answer, busy, className, later = false }: {
  questionId: string;
  answer: (keepAwake: boolean) => void;
  busy: boolean;
  className?: string;
  later?: boolean;
}) {
  const { t } = useTranslation();
  const words = keepAwakeAsking(t, later);
  return (
    <div role="group" aria-labelledby={questionId} className={cn('flex flex-col gap-1.5', className)} data-testid="keep-awake-question">
      <p id={questionId} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
        {words.question}
      </p>
      <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {words.hint}
      </p>
      <KeepAwakeAnswers answer={answer} busy={busy} size="sm" className="mt-1" />
    </div>
  );
}

/**
 * The choice in a Mac's details: a switch once the person has answered, and
 * the question itself while they never have, since a switch drawn off would
 * answer it for them. Marked as the setting an asleep Mac's connection line
 * lands on.
 */
export function KeepAwakeSetting({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  const mutation = useSetKeepAwake();
  const questionId = useId();
  const hintId = useId();
  const state = keepAwakeOf(computer);
  if (state === 'unoffered') return null;
  const busy = mutation.isPending || computer.status === 'deleted';
  const save = (keepAwake: boolean) => mutation.mutate({ computerId: computer.computer_id, on: keepAwake });
  return (
    <div data-setting="keepAwake" tabIndex={-1} className="mt-4 outline-hidden">
      {state === 'unasked' ? (
        <KeepAwakeAsk questionId={questionId} answer={save} busy={busy} />
      ) : (
        <>
          <dl className="computer-card-spec mt-0">
            <ToggleRow
              label={t('computer.keepAwake.label', 'Keep awake on power')}
              checked={state === 'on'}
              onChange={() => save(state !== 'on')}
              disabled={busy}
              describedBy={hintId}
            />
          </dl>
          <p id={hintId} className="mt-1.5 text-[12px]" style={{ color: 'var(--color-text-secondary)' }}>
            {state === 'on'
              ? t('computer.keepAwake.onHint', { name: computer.name })
              : t('computer.keepAwake.offHint', { name: computer.name })}
          </p>
        </>
      )}
    </div>
  );
}
