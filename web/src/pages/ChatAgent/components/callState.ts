import type { ToolCallProcessRecord } from './ToolCallDetailView';

/** `_createdAt` is stamped 1 on a reconnect, a sentinel rather than a time. */
const EPOCH_FLOOR_MS = 1_000_000_000_000;

/** When the page saw a call made; undefined for one a reconnect replayed. */
export function callStartedAt(proc: ToolCallProcessRecord | undefined): number | undefined {
  const at = proc?._createdAt;
  return typeof at === 'number' && at > EPOCH_FLOOR_MS ? at : undefined;
}

/** The part of a call's record that says where it stands. */
export interface CallState {
  isInProgress?: boolean;
  /** Its turn stopped until the user answers. */
  isPaused?: boolean;
  isComplete?: boolean;
  toolCallResult?: unknown;
}

/**
 * Whether a call may still answer: made, with nothing back yet, its turn not
 * over. The record alone says so (`openCalls.ts` keeps it true), so its row
 * and its panel cannot disagree.
 */
export function isCallOut(proc: CallState): boolean {
  return !!proc.isInProgress && !proc.isComplete && !proc.toolCallResult;
}

/** Whether a call that is out is running, rather than stopped until the user answers. */
export function isCallRunning(proc: CallState): boolean {
  return isCallOut(proc) && !proc.isPaused;
}
