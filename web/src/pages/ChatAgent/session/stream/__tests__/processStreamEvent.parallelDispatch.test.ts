// @vitest-environment node
/**
 * A reconnect settles the cards history replay left pending by the same rule
 * replay does (replayHistory.parallelDispatch.test.ts): two hand-offs approved
 * in one resume each take the result of their own call, whatever order the
 * results stream in.
 */
import { describe, expect, it } from 'vitest';
import type { HistoryInterruptInfo, SSEEvent } from '../../types';
import { buildStream } from './streamHarness';

const BUBBLE = 'history-assistant-0';

const pendingCard = (workspace: string) => ({ status: 'pending', question: `Job for ${workspace}`, workspace_name: workspace });

const pendingEntry = (proposalId: string, toolCallId: string): HistoryInterruptInfo => ({
  type: 'delegate_to_analyst', assistantMessageId: BUBBLE, proposalId, interruptId: proposalId, toolCallId,
});

function setup() {
  // Cards replayed in one order (b, a), results stream in the other (a, b).
  const unresolved = [pendingEntry('int-b', 'call-b'), pendingEntry('int-a', 'call-a')];
  const { process, bubble } = buildStream({
    messages: [{
      id: BUBBLE,
      role: 'assistant',
      analystProposals: { 'int-a': pendingCard('ws-a'), 'int-b': pendingCard('ws-b') },
    }],
    refs: { isReconnect: true, unresolvedHistoryInterruptRef: { current: unresolved } },
  });
  const dispatched = (toolCallId: string, workspace: string, thread: string) =>
    process({
      event: 'tool_call_result',
      tool_call_id: toolCallId,
      content: JSON.stringify({ success: true, workspace_id: workspace, thread_id: thread, status: 'dispatched' }),
    } as SSEEvent);
  const cards = () => bubble(BUBBLE).analystProposals as Record<string, Record<string, unknown>>;
  return { dispatched, cards, unresolved };
}

describe('reconnect: parallel dispatches', () => {
  it('gives each card the thread its own call dispatched', () => {
    const { dispatched, cards, unresolved } = setup();

    dispatched('call-a', 'ws-a', 'analyst-a');
    dispatched('call-b', 'ws-b', 'analyst-b');

    expect(cards()['int-a']).toMatchObject({ status: 'approved', workspace_id: 'ws-a', thread_id: 'analyst-a' });
    expect(cards()['int-b']).toMatchObject({ status: 'approved', workspace_id: 'ws-b', thread_id: 'analyst-b' });
    expect(unresolved).toEqual([]);
  });
});
