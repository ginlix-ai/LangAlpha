/** Which finished tool calls a screen reader hears: those that end while the reader is on the thread. */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useToolCallAnnouncer } from '../useToolCallAnnouncer';
import type { MessageRecord } from '../types';

const RUNNING = { isInProgress: true };
const DONE = { isInProgress: false, isComplete: true, toolCallResult: { content: 'ok' } };
/** As the stream leaves a call whose result arrived live (`handleToolCallResult`). */
const LIVE = { ...DONE, _settledAt: 1 };
const reply = (calls: Record<string, object>, more: Partial<MessageRecord> = {}): MessageRecord => ({
  id: 'a1', role: 'assistant',
  toolCallProcesses: Object.fromEntries(Object.entries(calls).map(([id, state]) => [id, { toolName: 'ExecuteCode', ...state }])),
  ...more,
});

/** The thread as it renders, and everything announced since it opened. */
function open(messages: MessageRecord[]) {
  // Each rendered value once: the region clears to '' before the next one.
  const regions: string[] = [''];
  const view = renderHook((props: { messages: MessageRecord[] }) => {
    const now = useToolCallAnnouncer(props.messages);
    if (now !== regions.at(-1)) regions.push(now);
  }, { initialProps: { messages } });
  return {
    show: (next: MessageRecord[]) => view.rerender({ messages: next }),
    said: () => {
      act(() => { vi.advanceTimersByTime(10_000); });
      return regions.filter(Boolean).length;
    },
  };
}

beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

describe('useToolCallAnnouncer', () => {
  it('says nothing of the calls a thread opens on, or of older pages', () => {
    const thread = open([]);
    const past = reply({ c1: DONE, c2: DONE }, { isHistory: true });
    thread.show([past]);
    thread.show([reply({ c0: DONE }, { id: 'a0', isHistory: true }), past]);
    expect(thread.said()).toBe(0);
  });

  it('says a live call that ends, one that was never drawn running included', () => {
    const thread = open([]);
    thread.show([reply({ c1: RUNNING })]);
    thread.show([reply({ c1: LIVE })]);
    expect(thread.said()).toBe(1);
    thread.show([reply({ c1: LIVE, c2: { ...LIVE, isFailed: true } })]);
    expect(thread.said()).toBe(2);
  });

  it('says a call the history left running once it ends', () => {
    const thread = open([reply({ c1: RUNNING }, { isHistory: true })]);
    thread.show([reply({ c1: DONE }, { isHistory: true })]);
    expect(thread.said()).toBe(1);
  });

  it('says nothing of what a reconnect catches up on, but says what ended while it was away', () => {
    const thread = open([reply({ c1: RUNNING })]);
    thread.show([reply({ c1: DONE, c2: DONE })]);
    expect(thread.said()).toBe(1);
    thread.show([reply({ c1: DONE, c2: DONE, c3: LIVE })]);
    expect(thread.said()).toBe(2);
  });
});
