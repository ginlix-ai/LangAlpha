/**
 * A hand-off the user approved in advance arms the report-back watch straight
 * from its tool_call_result (there was no approval click to arm it from). A
 * reconnect's replayed backlog arms it too: that backlog belongs to a run still
 * live, so its report-back is still owed, and an in-page reconnect does not
 * re-read /status to arm it any other way.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream } from './streamHarness';

const preapprovedDispatchedContent = JSON.stringify({
  success: true,
  preapproved: true,
  status: 'dispatched',
  report_back: true,
  thread_id: 'thread-1',
  workspace_id: 'ws-1',
});

function setup(isReconnect: boolean) {
  const { process, deps } = buildStream({ refs: { isReconnect } });
  const toolCallResult = (content: string) =>
    process({ event: 'tool_call_result', tool_call_id: 'tc1', content } as SSEEvent);
  return { deps, toolCallResult };
}

describe('tool_call_result arms the report-back watch', () => {
  it('arms it for a live preapproved dispatched result', () => {
    const { deps, toolCallResult } = setup(false);
    toolCallResult(preapprovedDispatchedContent);
    expect(deps.armReportBack).toHaveBeenCalledOnce();
  });

  it('arms it on a reconnect replay too', () => {
    const { deps, toolCallResult } = setup(true);
    toolCallResult(preapprovedDispatchedContent);
    expect(deps.armReportBack).toHaveBeenCalledOnce();
  });

  it('does not arm it for a result that was not preapproved', () => {
    const { deps, toolCallResult } = setup(false);
    toolCallResult(JSON.stringify({ success: true, status: 'dispatched', report_back: true }));
    expect(deps.armReportBack).not.toHaveBeenCalled();
  });
});
