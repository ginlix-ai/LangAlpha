import type { PlanStep, TurnStop } from '@/types/chat';
import type { StructuredError } from '@/utils/rateLimitError';
import { failureKeepsCard } from '../TextMessageContent';

/** What MessageList knows of a turn in a bot's chat, handed to the turn's
 *  last bubble as one object that stays the same while it says the same, so
 *  a bubble whose turn did not change keeps its memo (`planTurns`). */
export interface BotTurnInfo {
  /** When the turn started, epoch ms. */
  workStartedAt?: number;
  /** How many steps its request's plan had, 0 for none. */
  planSteps: number;
  /** The plan of the request the running turn works on, for its live bubble. */
  liveSteps?: readonly PlanStep[];
  /** What the running turn is doing now, for its live bubble
   *  (`liveActivityKey`); a plain value, so the info stays the same while it
   *  does. */
  liveActivity?: string;
  /** The turn has work to open under "See the work", and whether it is open. */
  hasWork: boolean;
  workOpen: boolean;
  onToggleWork?: (turnIndex: number) => void;
  /** The transcript's newest turn, whose line shows without a hover. */
  latestTurn: boolean;
  /** The newest turn waits on the person's answer. */
  waitingOnReader: boolean;
  /** The turn draws nothing of its own (`conversationVoice`), so once done
   *  it keeps a line only to open its work, and no actions. */
  silent?: boolean;
}

/**
 * How a turn of a bot's chat ended, for the one line its foot keeps: a
 * failure, unless it is one whose card stands instead (`failureKeepsCard`),
 * else a stop. The line carries the retry the bubble's actions would offer
 * (a failure's retry, a stop's regenerate, or for a message that was never
 * sent the retry that sends it whole), so the actions leave it out.
 * `ended` says the turn has settled; otherwise nothing ended and the
 * actions stand as offered.
 */
export function botTurnEnd<A extends { retry: boolean; regenerate: boolean }>(
  ended: boolean,
  failure: StructuredError | undefined,
  stopped: TurnStop | undefined,
  offered: A,
  retry: (() => void) | undefined,
  regenerate: (() => void) | undefined,
): { failure: StructuredError | null; stopped: TurnStop | null; onRetry: (() => void) | undefined; actions: A } {
  const failed = ended && failure && !failureKeepsCard(failure) ? failure : null;
  const stop = ended && !failure && stopped ? stopped : null;
  const onRetry = failed ? (offered.retry ? retry : undefined)
    : stop && offered.regenerate ? (stop === 'not_sent' ? retry : regenerate) : undefined;
  return { failure: failed, stopped: stop, onRetry, actions: onRetry ? { ...offered, retry: false, regenerate: false } : offered };
}
