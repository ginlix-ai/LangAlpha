import type { NotificationSegment, TextChunkMark } from '@/types/chat';
import type { ThreadFeedback } from '../../utils/api/feedback';

// Stable empty object to avoid defeating React.memo with fresh `|| {}` fallbacks
export const EMPTY_OBJ = {} as Record<string, never>;

// --- Shared Types ---

export type { MessageRecord } from '../../hooks/utils/types';

/** A turn without foldable work is `unfolded`. Both preferences use `live`
 * while running, `collapsed` for a settled answer, and `expanded` on request.
 * `process` keeps cards and activity summaries visible when there is no answer.
 * `quiet` is a bot's chat while the turn runs: what a collapsed turn would
 * keep shows as it arrives, and the work stays shut. */
export type FoldState = 'unfolded' | 'live' | 'quiet' | 'collapsed' | 'process' | 'expanded';

export type { ToolCallProcessRecord } from '../ToolCallDetailView';

/** Content segment from message data. A notification's own fields
 *  (`notice`, `detail`, …) are `NotificationSegment`'s. */
export interface ContentSegmentRecord extends Partial<Omit<NotificationSegment, 'type' | 'order'>> {
  type: string;
  content?: string;
  order: number;
  /** Text-only: where each live chunk ended (see `session/stream/textChunks`). */
  chunks?: TextChunkMark;
  reasoningId?: string;
  toolCallId?: string;
  subagentId?: string;
  questionId?: string;
  proposalId?: string;
  widgetId?: string;
}

/** Subagent info for opening subagent task tabs */
export interface SubagentInfo {
  subagentId: string;
  description?: string;
  type?: string;
  status?: string;
}

/** A turn's rating as a bubble reads it: the server's row, or only the
 *  rating a click settled on. */
export type FeedbackResult = { rating: string | null } & Partial<Omit<ThreadFeedback, 'rating'>>;
