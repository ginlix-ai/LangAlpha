/**
 * A chat's newest turn while its computer is away, for whichever view shows
 * the chat: how its message draws, and the row that says what it waits for.
 */
import type { ReactNode } from 'react';

import { useComputerWait } from '@/lib/threadLifecycle/computerWait';

import type { useChatMessages } from '../../hooks/useChatMessages';
import type { SharedThreadView } from '../../session/sharedThread';
import { useLiveSelect } from '../../session/stream/liveMessages';
import { newestTurnUnstarted } from '../messageList/turnProjection';
import { ComputerWaitNotice } from './ComputerWaitNotice';

type Chat = Pick<ReturnType<typeof useChatMessages>,
  'liveMessages' | 'isLoading' | 'isLoadingHistory' | 'turnStatus' | 'cancelComputerWait' | 'stopWorkflow'>;

interface ComputerHoldOptions {
  threadId: string | null | undefined;
  workspaceId: string;
  chat: Chat;
  /** The members of a shared workspace's thread, where only the turn's sender decides about it. */
  shared?: SharedThreadView;
  /** Another member's turn runs. */
  othersTurn?: boolean;
  readOnly?: boolean;
}

interface ComputerHold {
  /** The turn waits before it has done anything, so its message draws as not taken up yet. */
  holding: boolean;
  /** It goes on by itself, so nothing says it stopped. */
  awaitsComputer: boolean;
  notice: ReactNode;
}

export function useComputerHold({ threadId, workspaceId, chat, shared, othersTurn = false, readOnly = false }: ComputerHoldOptions): ComputerHold {
  const known = useComputerWait(threadId);
  const unstarted = useLiveSelect(chat.liveMessages, newestTurnUnstarted);
  // The stream of a turn this view runs still tries the computer.
  const reconnecting = chat.isLoading && chat.turnStatus.computerAway;
  const wait = reconnecting || known?.ended ? null : known;
  const began = wait ? wait.began : !unstarted;
  const mine = !readOnly && (!shared || (wait ? wait.userId === shared.me.userId : !othersTurn));
  return {
    holding: unstarted && (reconnecting || (!!known && !known.began)),
    awaitsComputer: !!known,
    // A thread still loading has no transcript for the row to stand under.
    notice: threadId && !chat.isLoadingHistory && (reconnecting || wait) ? (
      <ComputerWaitNotice
        threadId={threadId}
        workspaceId={workspaceId}
        wait={wait}
        began={began}
        mine={mine}
        onStop={() => void (wait ? chat.cancelComputerWait(wait) : chat.stopWorkflow())}
      />
    ) : null,
  };
}
