/**
 * The keep-awake question, asked once right after this Mac is added from the
 * Computers dialog or a move. Neither answer is picked for the person; closing it
 * leaves the question standing in the computer's details.
 */
import { useId } from 'react';
import { useTranslation } from 'react-i18next';

import { ModalShell } from '@/components/ui/ModalShell';

import { useSetKeepAwake } from '../hooks/useMachineChoice';
import { KeepAwakeAnswers, keepAwakeAsking } from './keepAwakeUi';

function KeepAwakeDialog({ computerId, onClose }: { computerId: string; onClose: () => void }) {
  const { t } = useTranslation();
  const titleId = useId();
  const mutation = useSetKeepAwake();
  // The switch moves at once and a refusal is toasted, so the answer closes it.
  const answer = (keepAwake: boolean) => {
    mutation.mutate({ computerId, on: keepAwake });
    onClose();
  };
  const footer = <KeepAwakeAnswers answer={answer} className="items-center justify-end" />;
  const words = keepAwakeAsking(t, true);
  return (
    <ModalShell
      labelId={titleId}
      title={words.question}
      onClose={onClose}
      width="narrow"
      density="form"
      stacked
      footer={footer}
    >
      <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }} data-testid="keep-awake-dialog">
        {words.hint}
      </p>
    </ModalShell>
  );
}

export default KeepAwakeDialog;
