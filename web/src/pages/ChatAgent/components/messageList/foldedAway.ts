import { countDedupedSources, type ProvenanceRecord } from '@/types/chat';
import { shownStop } from '../../session/stream/stopBubble';
import { holdsAnswerText, type ContentProjection } from './contentProjection';
import type { FoldState, MessageRecord } from './types';

/**
 * How many distinct sources an assistant message read, as its Sources pill
 * counts them. A subagent's transcript has no pill. The one place both the
 * bubble and the list read it.
 */
export function messageSourceCount(message: MessageRecord, isSubagentView?: boolean): number {
  if (isSubagentView || message.role !== 'assistant') return 0;
  return countDedupedSources(message.provenanceRecords as Record<string, ProvenanceRecord> | undefined);
}

/**
 * Whether a bubble draws nothing because its turn is folded. A folded turn
 * keeps out only its answer: a mid-turn bubble's activity is behind the fold
 * row, and so is its prose unless some of it reads as an answer. Once that is
 * taken away a bubble can have nothing left to draw. The list reads it too, so
 * rows on either side of such a bubble count as adjacent.
 */
export function isFoldedAway({ fold, message, projection, isTurnTail, endsReply, sourceCount, bot }: {
  fold: FoldState;
  message: MessageRecord;
  projection: ContentProjection;
  isTurnTail: boolean;
  endsReply: boolean;
  /** `messageSourceCount` of the message: a Sources pill keeps its bubble. */
  sourceCount: number;
  /** A bot's chat, whose bubbles draw no pill: it counts the sources on the
   *  turn's line instead. */
  bot: boolean;
}): boolean {
  return (fold === 'collapsed' || fold === 'quiet')
    && message.role === 'assistant'
    && !isTurnTail
    && !holdsAnswerText(projection, endsReply)
    && !message.error
    && !shownStop(message, isTurnTail)
    && (bot || sourceCount === 0)
    && !projection.hasRetained;
}
