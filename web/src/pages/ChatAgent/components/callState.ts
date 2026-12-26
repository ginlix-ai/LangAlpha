import type { ToolCallProcessRecord } from './ToolCallDetailView';

/** `_createdAt` is stamped 1 on a reconnect, a sentinel rather than a time. */
const EPOCH_FLOOR_MS = 1_000_000_000_000;

/** When the page saw a call made; undefined for one a reconnect replayed. */
export function callStartedAt(proc: ToolCallProcessRecord | undefined): number | undefined {
  const at = proc?._createdAt;
  return typeof at === 'number' && at > EPOCH_FLOOR_MS ? at : undefined;
}

/** Whether a call is still out: made, with nothing back yet and its turn still going. */
export function isCallRunning(proc: ToolCallProcessRecord): boolean {
  return !!proc.isInProgress && !proc.isComplete && !proc.toolCallResult;
}
