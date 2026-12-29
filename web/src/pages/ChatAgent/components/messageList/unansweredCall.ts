import type { ToolCallProcessRecord } from './types';
import type { ToolCallData, ToolCallResultData } from './activityTypes';

/** What the agent runtime leaves, on the thread's next turn, on a call that
 *  never answered: "was cancelled" from older deepagents, "did not complete"
 *  from newer ones, which also mark it as an error. Its "could not be
 *  executed" line (malformed arguments) is deliberately absent, since nothing
 *  ran there. It names the call, so a command that prints such a line of
 *  another call is not taken for one. */
const LEFT_UNANSWERED = /^Tool call \S+ with id (\S+) (?:was cancelled|did not complete)\b/;

/** Whether a call that is over never answered, as when its turn was stopped:
 *  it has no result, or only the line the runtime left in its place. */
export function isUnanswered(proc: ToolCallProcessRecord): boolean {
  const result = proc.toolCallResult as ToolCallResultData | null | undefined;
  if (!result) return true;
  const named = typeof result.content === 'string' ? LEFT_UNANSWERED.exec(result.content.trim())?.[1] : undefined;
  return named !== undefined && named === (proc.toolCall as ToolCallData | undefined)?.id;
}
