import { useCallback } from 'react';
import { useLocation, useNavigate } from 'react-router';
import type { ConversationQuote } from '@/types/chat';
import { useArrival } from '../../hooks/useArrival';
import type { LocationState } from './types';
import { useTurnJump } from './useTurnJump';

/**
 * Opens the thread at the turn a navigation names (`LocationState.focusTurn`,
 * a linked thread's), once the thread's entry has landed (useTurnJump). A
 * search's find is in the address instead, and useThreadFind takes it. The
 * route state forgets the jump as it is taken, so a refresh does not jump
 * again, and keeps everything else it carries.
 *
 * The `openQuoted` it returns takes a quote's press the same way, to the
 * quote's original, paging in its turn when it is older than any loaded.
 */
export function useFocusTurn(options: Parameters<typeof useTurnJump>[0]) {
  const { pathname, search, state } = useLocation();
  const navigate = useNavigate();
  const turnJump = useTurnJump(options);
  const { jump } = turnJump;
  useArrival(options.isActive, () => {
    const navState = state as LocationState | null;
    const turn = navState?.focusTurn;
    if (turn === undefined) return;
    if (turn === 'latest' || (Number.isInteger(turn) && turn >= 0)) {
      jump({ target: turn, runId: navState?.focusRunId });
    }
    navigate({ pathname, search }, { replace: true, state: { ...navState, focusTurn: undefined, focusRunId: undefined } });
  });

  const openQuoted = useCallback((quote: ConversationQuote) => jump({ target: quote }), [jump]);
  return { ...turnJump, openQuoted };
}
