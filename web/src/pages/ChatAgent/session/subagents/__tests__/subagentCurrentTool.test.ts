// @vitest-environment node
/** What a subagent's card says is running as its calls' results come in. */
import { expect, it, vi } from 'vitest';
import { handleSubagentToolCallResult, handleSubagentToolCalls } from '../liveEventHandlers';
import type { StreamRefs } from '../../streamRefs';

it('a second result that fails clears the tool a first good one left standing', () => {
  const updateSubagentCard = vi.fn();
  const shared = { taskId: 'k3', assistantMessageId: 'm1', refs: { subagentStateRefs: {} } as unknown as StreamRefs, updateSubagentCard };
  const result = (content: string) => {
    handleSubagentToolCallResult({ ...shared, toolCallId: 'a', result: { content, content_type: 'text', tool_call_id: 'a' } });
    return updateSubagentCard.mock.lastCall?.[1].currentTool;
  };
  handleSubagentToolCalls({ ...shared, toolCalls: [{ id: 'a', name: 'Read', args: {} }, { id: 'b', name: 'Grep', args: {} }] });

  expect(result('ok')).toBe('Grep');
  expect(result('ERROR: gone')).toBe('');
});
