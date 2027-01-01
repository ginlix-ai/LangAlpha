// @vitest-environment node
/**
 * A reply whose last request was billed to usage credits gets its notice
 * live, under the reply's text: once, and only for the main agent.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream, liveBubble } from './streamHarness';

function setup() {
  const { process, deps, bubble } = buildStream({
    messages: [liveBubble('a1', { content: 'Done.', contentSegments: [{ type: 'text', content: 'Done.', order: 1 }] })],
    refs: { contentOrderCounterRef: { current: 1 } },
  });
  const notices = () => (bubble().contentSegments as Array<Record<string, unknown>>).filter((s) => s.type === 'notification');
  return { process, refreshClaudeCode: deps.refreshClaudeCode, notices };
}

const billed = (agent: string, eventId: number) => ({
  event: 'claude_code_plan', thread_id: 'thread-1', agent, reason: 'billed_credits', window: 'five_hour',
  until: '2026-11-06T20:40:00Z', _eventId: eventId,
}) as unknown as SSEEvent;

describe('live: a reply billed to usage credits', () => {
  it('draws its notice once, and none for a subagent', () => {
    const { process, notices } = setup();
    process(billed('task:k3', 4));
    process(billed('model:abc', 5));
    process(billed('model:abc', 6));
    expect(notices()).toEqual([
      { type: 'notification', order: 5, notice: { kind: 'planBilled', window: 'five_hour', until: '2026-11-06T20:40:00Z' } },
    ]);
  });

  it('rereads the Claude plan for a main agent notice, and for none else', () => {
    const { process, refreshClaudeCode } = setup();
    process(billed('task:k3', 4));
    process({ ...billed('model:abc', 5), window: 'thirty_day' } as unknown as SSEEvent);
    expect(refreshClaudeCode).not.toHaveBeenCalled();
    process(billed('model:abc', 6));
    expect(refreshClaudeCode).toHaveBeenCalledTimes(1);
  });
});
