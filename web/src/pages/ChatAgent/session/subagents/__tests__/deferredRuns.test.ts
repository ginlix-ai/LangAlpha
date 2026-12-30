// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { SSEEvent } from '../../types';
import { countDeferredCalls, countTaskCalls, omittedKey, splitDeferred } from '../deferredRuns';

const ev = (event: string, fields: Record<string, unknown> = {}) => ({ event, agent: 'task:t', ...fields }) as unknown as SSEEvent;
const omitted = (turn: number, calls = 1) =>
  ev('task_frames_omitted', { turn_index: turn, response_id: `r${turn}`, tool_call_count: calls });

describe('splitDeferred', () => {
  it('holds back everything up to the last unread run, so no transcript has a gap', () => {
    const text = ev('message_chunk', { content: 'between' });
    const calls = ev('tool_calls', { tool_calls: [{ id: 'a' }, { id: 'b' }] });
    const tokens = ev('context_window', { action: 'token_usage' });
    const live = ev('message_chunk', { content: 'running' });
    const lane = [omitted(1, 3), tokens, text, calls, omitted(2), live];

    const { ready, deferred } = splitDeferred(lane, new Map());
    // Tokens count whether or not the transcript is there.
    expect(ready).toEqual([tokens, live]);
    expect(deferred).toEqual([omitted(1, 3), text, calls, omitted(2)]);
    expect(countDeferredCalls(deferred)).toBe(6);
  });

  it('puts the frames read where their stand-in was', () => {
    const read = ev('message_chunk', { content: 'read' });
    const tail = ev('message_chunk', { content: 'tail' });
    expect(splitDeferred([omitted(1), tail], new Map([[omittedKey(omitted(1)), [read]]])))
      .toEqual({ ready: [read, tail], deferred: [] });
  });

  it('reads a turn sent again apart from the one it replaced', () => {
    const again = ev('task_frames_omitted', { turn_index: 1, response_id: 'other' });
    expect(splitDeferred([again], new Map([[omittedKey(omitted(1)), []]])).deferred).toEqual([again]);
  });
});

describe('countTaskCalls', () => {
  const card = [{ toolCallProcesses: { a: {}, b: {} } }];
  const entry = { deferred: [omitted(1, 3), omitted(2, 2)], toolCalls: 5, projectedRunStartedMs: 200 };
  const run = (startedAtMs: number) => ({ taskId: 'task:t', startedAtMs });

  it("counts a run on the card once when a reload left it out too", () => {
    expect(countTaskCalls(card, entry, run(200))).toBe(5);
  });

  it('adds a run replay has not seen to the ones still to be read', () => {
    expect(countTaskCalls(card, entry, run(300))).toBe(7);
  });
});
