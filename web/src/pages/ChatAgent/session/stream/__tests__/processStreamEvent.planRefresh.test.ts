// @vitest-environment node
/**
 * The end of a turn rereads the Claude plan behind the user's Claude Code
 * tokens, which its requests report, so the picker's meter and the
 * composer's row do not keep the plan from before it. A subagent's run end
 * does not.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream } from './streamHarness';

function setup() {
  const { process, deps } = buildStream();
  return { process, refreshClaudeCodePlan: deps.refreshClaudeCodePlan };
}

describe('the end of a turn', () => {
  it.each(['success', 'cancelled'])('rereads the Claude plan once the main agent\'s run ends (%s)', (outcome) => {
    const { process, refreshClaudeCodePlan } = setup();
    process({ event: 'message_chunk', agent: 'model:abc', content_type: 'text', content: 'Done.' } as unknown as SSEEvent);
    expect(refreshClaudeCodePlan).not.toHaveBeenCalled();
    process({ event: 'run_end', thread_id: 'thread-1', agent: 'model:abc', outcome } as unknown as SSEEvent);
    expect(refreshClaudeCodePlan).toHaveBeenCalledOnce();
  });

  it('leaves it to the main run when a subagent\'s run ends', () => {
    const { process, refreshClaudeCodePlan } = setup();
    process({ event: 'run_end', thread_id: 'thread-1', agent: 'task:k3', outcome: 'success' } as unknown as SSEEvent);
    expect(refreshClaudeCodePlan).not.toHaveBeenCalled();
  });
});
