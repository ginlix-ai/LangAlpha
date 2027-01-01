import { describe, expect, it } from 'vitest';
import { renderHook } from '@testing-library/react';
import { useTaskTelemetry } from '../SubagentTelemetryContext';
import { createWorkflowRunState } from '../../session/subagents/workflowRunState';

describe('useTaskTelemetry', () => {
  it("reads a workflow run from its live card, and from history while no card holds one", () => {
    const live = createWorkflowRunState({ name: 'live' });
    const replayed = createWorkflowRunState({ name: 'replayed' });
    const cards = { 'subagent-task:t1': { subagentData: { workflowRun: live } }, 'subagent-task:t2': { subagentData: {} } };
    const session = {
      resolveSubagentIdToAgentId: (id: string) => `task:${id}`,
      getSubagentHistory: (id: string) => (id === 't4' ? null : { workflowRun: replayed }),
      getTaskRuns: () => [],
    };
    type Args = Parameters<typeof useTaskTelemetry>;
    const { result } = renderHook(() => useTaskTelemetry(cards as unknown as Args[0], session as unknown as Args[1]));

    expect(['t1', 't2', 't3', 't4'].map(result.current.resolveWorkflowRun)).toEqual([live, replayed, replayed, undefined]);
  });
});
