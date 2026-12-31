/**
 * Tells, as a toast, that a computer's move wants its owner (the report is
 * ready) or how it ended, unless a dialog is showing it. Mounted beside
 * `WorkspaceMoveOutcomes`; several mounts are fine, since each is told once.
 */
import { useEffect, useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';

import { ToastAction } from '@/components/ui/toast';
import { toast } from '@/components/ui/use-toast';
import type { Computer } from '@/types/api';

import { openComputersPanel } from '../hooks/computerPanelStore';
import { followComputerMove, followedComputerMoves, isComputerMoveOpen, isComputerMoveRunning, tellComputerMove, useComputerMove } from '../hooks/useComputerMove';
import { useMoveShowing } from '../hooks/useWorkspaceMove';
import { computerMoveTargetName } from './computerMoveText';

const NONE: readonly Computer[] = [];

export function ComputerMoveOutcomes({ computers = NONE }: { computers: readonly Computer[] | undefined }) {
  const followed = useSyncExternalStore(followedComputerMoves.subscribe, followedComputerMoves.get);
  useEffect(() => {
    for (const c of computers) if (isComputerMoveOpen(c.move)) followComputerMove(c.computer_id);
  }, [computers]);
  return (
    <>
      {computers.filter((c) => followed.has(c.computer_id)).map((c) => (
        <MoveOutcome key={c.computer_id} computer={c} computers={computers} />
      ))}
    </>
  );
}

function MoveOutcome({ computer, computers }: { computer: Computer; computers: readonly Computer[] }) {
  const { t } = useTranslation();
  const { computer_id: computerId, name } = computer;
  const showing = useMoveShowing(computerId);
  const { data: move } = useComputerMove(computerId);

  useEffect(() => {
    if (!move || isComputerMoveRunning(move) || !tellComputerMove(move)) return;
    // Told by the dialog, or cancelled, which changed nothing.
    if (showing || move.phase === 'cancelled') return;
    if (move.phase === 'done') {
      toast({ title: t('workspace.move.done', { computer: computerMoveTargetName(move, computers, t) }), description: name });
      return;
    }
    const review = t('computers:computer.move.review');
    const action = (
      <ToastAction altText={review} onClick={() => openComputersPanel({ view: 'details', computerId, move: true })}>{review}</ToastAction>
    );
    if (move.phase === 'ready') {
      const unsaved = move.report?.unsaved_count ?? 0;
      toast({
        title: t('computers:computer.move.readyTitle', { name }),
        description: unsaved ? t('computers:computer.move.unsavedCount', { count: unsaved }) : undefined,
        duration: 10_000,
        action,
      });
      return;
    }
    toast({
      variant: 'destructive',
      title: t('workspace.move.failedTitle', { name: move.error?.workspace_name ?? name }),
      description: move.error?.message,
    });
  }, [move, showing, computerId, name, computers, t]);

  return null;
}
