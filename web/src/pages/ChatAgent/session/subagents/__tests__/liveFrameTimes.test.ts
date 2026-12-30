// @vitest-environment node
/**
 * A subagent's thought, and the message its run opened, are timed by when its
 * writer captured the frame, not by when this page drew it: a replayed
 * backlog arrives all at once. A frame that carries no time leaves them
 * untimed rather than stamped now.
 */
import { describe, it, expect, vi } from 'vitest';
import { handleSubagentMessageChunk, handleSubagentToolCalls } from '../liveEventHandlers';
import type { StreamRefs } from '../../streamRefs';

const TASK = 'task:Qm3xLp';
const MESSAGE = 'subagent-task:Qm3xLp-assistant-0';

function setup() {
  const refs = {
    contentOrderCounterRef: { current: 0 },
    currentReasoningIdRef: { current: null },
    currentToolCallIdRef: { current: null },
    subagentStateRefs: {},
  } as unknown as StreamRefs;
  const updateSubagentCard = vi.fn();
  const calls = (atMs?: number, ...ids: string[]) =>
    handleSubagentToolCalls({
      taskId: TASK,
      assistantMessageId: MESSAGE,
      toolCalls: ids.map((id) => ({ id, name: 'bash', args: {} })),
      refs,
      updateSubagentCard,
      atMs,
    });
  const signal = (content: 'start' | 'complete', atMs?: number) =>
    handleSubagentMessageChunk({
      taskId: TASK,
      assistantMessageId: MESSAGE,
      contentType: 'reasoning_signal',
      content,
      finishReason: undefined,
      refs,
      updateSubagentCard,
      atMs,
    });
  const text = (content: string, finishReason?: string) =>
    handleSubagentMessageChunk({
      taskId: TASK, assistantMessageId: MESSAGE, contentType: 'text', content, finishReason, refs, updateSubagentCard,
    });
  const message = () => refs.subagentStateRefs![TASK].messages.find((m) => m.id === MESSAGE) as Record<string, unknown>;
  const thought = () => Object.values(message().reasoningProcesses as Record<string, Record<string, unknown>>)[0];
  return { refs, calls, signal, text, message, thought };
}

describe('live subagent thought times', () => {
  it('times a thought by its frames, though the backlog lands in one instant', () => {
    vi.useFakeTimers({ toFake: ['Date'], now: 9_000 });
    try {
      const { signal, message, thought } = setup();
      signal('start', 1_000);
      signal('complete', 4_000);
      expect(thought()).toMatchObject({ reasoningComplete: true, elapsedMs: 3_000 });
      // The message keeps when its run wrote it, which places its prose.
      expect(message()).toMatchObject({ openedAtMs: 1_000 });
    } finally {
      vi.useRealTimers();
    }
  });

  it('leaves a reconnect\'s thought untimed when its frames carry no time', () => {
    const { refs, signal, message, thought } = setup();
    refs.isReconnect = true;
    signal('start');
    signal('complete');
    expect(thought()).toMatchObject({ reasoningComplete: true, elapsedMs: undefined });
    expect(message()).not.toHaveProperty('openedAtMs');
  });

  it('stamps the message a call opens with the call\'s time', () => {
    const { calls, message } = setup();
    calls(2_000, 'a');
    expect(message()).toMatchObject({ openedAtMs: 2_000 });
  });

  it('gives an untimed message its first call\'s time, and keeps it', () => {
    const { signal, calls, message } = setup();
    signal('start');
    expect(message()).not.toHaveProperty('openedAtMs');
    calls(2_000, 'a');
    calls(3_000, 'b');
    expect(message()).toMatchObject({ openedAtMs: 2_000 });
  });
});

describe('a subagent reply that stopped short', () => {
  it.each([
    ['said nothing', '', 'refusal'],
    ['replays its finish on its text', 'Revenue was $1', 'length'],
  ])('marks the card: one that %s', (_name, content, finishReason) => {
    const { refs, message } = setup();
    handleSubagentMessageChunk({
      taskId: TASK, assistantMessageId: MESSAGE, contentType: 'text', content, finishReason, refs, updateSubagentCard: vi.fn(),
    });
    expect(message()).toMatchObject({ stopped: finishReason });
  });
});

describe('how a live subagent reply ended', () => {
  it('says a reply was cut off until the task writes on', () => {
    const { text, message } = setup();
    text('Half an ans');
    text('', 'length');
    expect(message().stopped).toBe('length');

    // Claude Code asks for the rest by itself, and its reply sends no finish.
    text('wer, and the rest.');
    expect(message()).toMatchObject({ content: 'Half an answer, and the rest.' });
    expect(message().stopped).toBeUndefined();
  });

  it('says so when the rest is cut off too', () => {
    const { text, message } = setup();
    text('Half', 'length');
    text(' and more');
    text('', 'length');
    expect(message().stopped).toBe('length');
  });
});
