// @vitest-environment node
/**
 * A cancel from outside the tab ends the run's own stream with a bare
 * `run_end {outcome: "cancelled"}`. The bubble settles as stopped on it, its
 * open thought and tool rows closed, the way a reload shows the turn; left
 * open, the thought's clock ticks on until a reload.
 */
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { buildStream } from './streamHarness';

function setup() {
  const stream = buildStream();
  const thinking = () => {
    stream.process({ event: 'message_chunk', content_type: 'reasoning_signal', content: 'start' } as SSEEvent);
    stream.process({ event: 'message_chunk', content_type: 'reasoning', content: 'Bond markets began' } as SSEEvent);
  };
  return { ...stream, thinking };
}

const runEnd = (outcome: string) => ({ event: 'run_end', thread_id: 'thread-1', run_id: 'run-1', outcome } as SSEEvent);

describe('live: the stream of a run cancelled from elsewhere', () => {
  it('settles the bubble as stopped and closes its open thought', () => {
    const { process, bubble, thinking } = setup();
    thinking();
    expect(Object.values(bubble().reasoningProcesses as Record<string, Record<string, unknown>>)[0].isReasoning).toBe(true);

    process(runEnd('cancelled'));

    expect(bubble()).toMatchObject({ isStreaming: false, stopped: true });
    const thought = Object.values(bubble().reasoningProcesses as Record<string, Record<string, unknown>>)[0];
    expect(thought.isReasoning).toBe(false);
    expect(typeof thought.elapsedMs).toBe('number');
  });

  it('folds a tool row still in progress', () => {
    const { process, bubble } = setup();
    process({ event: 'tool_calls', tool_calls: [{ id: 'call-1', name: 'WebFetch', args: { url: 'https://example.com' } }] } as SSEEvent);
    const before = (bubble().toolCallProcesses as Record<string, Record<string, unknown>>)['call-1'];
    expect(before.isInProgress).toBe(true);

    process(runEnd('cancelled'));

    expect((bubble().toolCallProcesses as Record<string, Record<string, unknown>>)['call-1'])
      .toMatchObject({ isInProgress: false, isComplete: true });
  });

  it('takes the thread\'s token totals from the same frame', () => {
    const { process, bubble, rt } = setup();

    process({ ...runEnd('cancelled'), token_totals: { input_tokens: 1200, output_tokens: 340 } } as SSEEvent);

    expect(bubble()).toMatchObject({ isStreaming: false, stopped: true });
    const apply = rt.setTokenUsage.mock.calls[0][0] as (prev: null) => Record<string, unknown>;
    expect(apply(null)).toMatchObject({ totalInput: 1200, totalOutput: 340, fromServer: true });
  });

  it('takes what the next send summarizes from the same frame, and leaves it owed when the frame could not say', () => {
    const { process, rt } = setup();

    process({ ...runEnd('cancelled'), next_summary: { reason: 'cold', at: 1_700_000_000_000, now: 1_700_000_000_000 } } as SSEEvent);
    process({ ...runEnd('cancelled'), next_summary: { reason: 'rebuild', at: 1_700_000_000_000, now: 1_700_000_000_000 } } as SSEEvent);
    process({ ...runEnd('cancelled'), next_summary: null } as SSEEvent);
    expect(rt.nextSummaryOwedRef.current).toBe(false);

    process(runEnd('cancelled'));

    expect(rt.setNextSummary.mock.calls).toEqual([
      [{ reason: 'cold', at: 1_700_000_000_000, now: 1_700_000_000_000 }],
      [{ reason: 'rebuild', at: 1_700_000_000_000, now: 1_700_000_000_000 }],
      [null],
    ]);
    expect(rt.nextSummaryOwedRef.current).toBe(true);
  });

  it('leaves a run that completed for its owner to settle', () => {
    const { process, bubble, thinking } = setup();
    thinking();

    process(runEnd('completed'));

    expect(bubble().stopped).toBeUndefined();
    expect(bubble().isStreaming).toBe(true);
  });
});
