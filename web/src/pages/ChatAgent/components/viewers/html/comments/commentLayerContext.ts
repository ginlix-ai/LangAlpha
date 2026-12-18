import { createContext, useContext } from 'react';
import { useThreadFlags } from '@/lib/threadLifecycle/store';
import type { ArtifactComment } from '@/types/api';
import { describeComment, pinState, type CommentLook } from '../../../artifactComments/commentModel';
import type { CommentDestinations } from '../../../artifactComments/destinations';
import type { CommentCalls } from './commentStore';
import type { CommentActions } from './useCommentActions';

/** What every pin and card on one comment layer shares (`useLayerSending`). */
export interface CommentLayerValue {
  actions: CommentActions;
  /** The chat beside the file, where a comment's thread goes without saying; null in the standalone view. */
  besideThreadId: string | null;
  /** Where the file's comments go, which every card's moves are decided by. */
  destinations: CommentDestinations;
  /** A turn is running on the thread the comment went to. */
  runningFor: (comment: ArtifactComment) => boolean;
}

/** The owner's records' moves, or a store's own box and calls (`StoreSending`). */
export type LayerShared = CommentLayerValue | { calls: CommentCalls };

export const CommentLayerContext = createContext<LayerShared | null>(null);

export function useCommentLayer(): LayerShared {
  const layer = useContext(CommentLayerContext);
  if (!layer) throw new Error('A comment pin or card is drawn outside its layer.');
  return layer;
}

/**
 * How a comment reads on this layer, its send from here and the turn on its
 * thread included. The turn is the user feed's lifecycle store's, which the
 * app keeps for every thread whatever is mounted. The chat beside the file
 * says it too (`runningFor`), for the one moment the store cannot: a send
 * there runs before the feed has heard of its run, or before its new chat
 * has a thread at all.
 */
export function useCommentLook(comment: ArtifactComment): CommentLook {
  const layer = useCommentLayer();
  const run = useThreadFlags(comment.thread_id ?? '');
  // A store's own calls reach no agent and keep no send: anyone answers it.
  if ('calls' in layer) {
    return { state: pinState(comment), working: false, reached: false, canReply: true, pending: false, refusal: null, needsRetry: false };
  }
  const running = run.isRunning || layer.runningFor(comment);
  return describeComment(comment, layer.actions.sendState(comment), running, !running && run.status === 'failed');
}
