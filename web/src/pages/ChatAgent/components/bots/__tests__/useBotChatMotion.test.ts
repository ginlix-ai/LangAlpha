import { createRef } from 'react';
import { applyFeedEvent, resetThreadLifecycle } from '@/lib/threadLifecycle/store';
import { act, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createAssistantMessage } from '../../../hooks/utils/messageHelpers';
import { finalizeAssistantMessage } from '../../../session/stream/finalizeMessage';
import { type BotMotionHandle, useBotChatMotion } from '../useBotChatMotion';

const last = createAssistantMessage('a', 1);
const motionRef = createRef<BotMotionHandle>();
const running = { motionRef, threadId: 't', running: true, waiting: false, last };
const settled: typeof running = { ...running, running: false, last: finalizeAssistantMessage(last, 'completed') };

describe('bot chat motion', () => {
  afterEach(() => {
    vi.useRealTimers();
    resetThreadLifecycle();
  });

  it('waits for both sources to settle and reacts only once to a local completion', () => {
    vi.useFakeTimers();
    const run = { thread_id: 't', run_id: 'r', run_seq: 1 };
    applyFeedEvent({ ...run, type: 'run_started', status: 'running' });
    const { result, rerender } = renderHook(useBotChatMotion, { initialProps: running });
    act(() => { motionRef.current!.onActivity('message'); });
    expect(result.current).toBe('speaking');
    rerender(settled);
    act(() => vi.advanceTimersByTime(2000));
    expect(result.current).toBe('working');
    act(() => applyFeedEvent({ ...run, type: 'run_settled', status: 'completed' }));
    expect(result.current).toBe('done');
    act(() => vi.advanceTimersByTime(1200));
    expect(result.current).toBe('idle');
  });

  it('only clears the pose of the bubble that still owns it', () => {
    const { result } = renderHook(useBotChatMotion, { initialProps: running });
    let first!: () => void;
    let next!: () => void;
    act(() => { first = motionRef.current!.onActivity('read'); });
    act(() => { next = motionRef.current!.onActivity('read'); });
    act(() => first());
    expect(result.current).toBe('reading');
    act(() => next());
    expect(result.current).toBe('working');
  });

  it('a question takes priority over work and does not celebrate the pause', () => {
    const { result, rerender } = renderHook(useBotChatMotion, { initialProps: running });
    act(() => { motionRef.current!.onActivity('code'); });
    expect(result.current).toBe('coding');
    rerender({ ...running, waiting: true });
    expect(result.current).toBe('waiting');
    rerender({ ...settled, waiting: true });
    expect(result.current).toBe('waiting');
    rerender(settled);
    expect(result.current).toBe('idle');
  });

  it('does not replay an old finish or carry a result across threads', () => {
    const { result, rerender } = renderHook(useBotChatMotion, { initialProps: settled });
    expect(result.current).toBe('idle');
    rerender(running);
    rerender({ ...settled, threadId: 'other' });
    expect(result.current).toBe('idle');
  });

  it.each([
    ['completed', 'done'], ['failed', 'blocked'], ['stopped', 'idle'], ['disconnected', 'idle'],
  ] as const)('reacts once to %s', (end, pose) => {
    vi.useFakeTimers();
    const { result, rerender } = renderHook(useBotChatMotion, { initialProps: running });
    rerender({ ...settled, last: finalizeAssistantMessage(last, end) });
    expect(result.current).toBe(pose);
    act(() => vi.advanceTimersByTime(1200));
    expect(result.current).toBe('idle');
  });
});
