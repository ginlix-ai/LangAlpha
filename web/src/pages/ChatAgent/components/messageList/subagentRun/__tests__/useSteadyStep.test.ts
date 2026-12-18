import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  BOT_LIVE_BETWEEN_GRACE_MS,
  BOT_LIVE_STEP_DWELL_MS,
  BOT_LIVE_STEP_HOLD_MS,
  BOT_LIVE_STEP_LINGER_MS,
  STATUS_HOLD_MS,
  SUBAGENT_BETWEEN_GRACE_MS,
  SUBAGENT_STEP_DWELL_MS,
  SUBAGENT_STEP_LINGER_MS,
} from '../../liveZoneTiming';
import { useSteadyStep, type Step, type StepTiming } from '../useSteadyStep';

describe('useSteadyStep', () => {
  beforeEach(() => { vi.useFakeTimers(); });
  afterEach(() => { vi.useRealTimers(); });

  type Props = { step: string; steady: boolean; between?: boolean };
  const render = (step: string, steady = true) => {
    const hook = renderHook(
      (p: Props) => useSteadyStep({ text: p.step, ...(p.between ? { between: true as const } : {}) }, p.steady).text,
      { initialProps: { step, steady } as Props },
    );
    return hook;
  };

  it('takes a step at once onto an empty line', () => {
    const { result, rerender } = render('');
    rerender({ step: 'Searching', steady: true });
    expect(result.current).toBe('Searching');
  });

  it('holds a step for its dwell before a newer one takes the line', () => {
    const { result, rerender } = render('Searching');
    rerender({ step: 'Fetching', steady: true });
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_DWELL_MS - 100); });
    expect(result.current).toBe('Searching');
    act(() => { vi.advanceTimersByTime(100); });
    expect(result.current).toBe('Fetching');
  });

  it('never shows a call that returned within the hold', () => {
    const { result, rerender } = render('Searching');
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_DWELL_MS); });
    rerender({ step: 'Running a command', steady: true });
    act(() => { vi.advanceTimersByTime(STATUS_HOLD_MS - 10); });
    rerender({ step: '', steady: true });
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_LINGER_MS); });
    expect(result.current).toBe('');
  });

  it('keeps a step through the gap between two calls', () => {
    const { result, rerender } = render('Searching');
    rerender({ step: '', steady: true });
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_LINGER_MS - 100); });
    expect(result.current).toBe('Searching');
    rerender({ step: 'Fetching', steady: true });
    act(() => { vi.advanceTimersByTime(STATUS_HOLD_MS); });
    expect(result.current).toBe('Fetching');
  });

  it('follows the line as given once the run is not working', () => {
    const { result, rerender } = render('Searching');
    rerender({ step: 'Margins held', steady: false });
    expect(result.current).toBe('Margins held');
  });

  it('names the time between calls only once it lasts', () => {
    const { result, rerender } = render('Searching');
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_DWELL_MS); });
    rerender({ step: 'Thinking', steady: true, between: true });
    act(() => { vi.advanceTimersByTime(SUBAGENT_BETWEEN_GRACE_MS - 10); });
    expect(result.current).toBe('Searching');
    act(() => { vi.advanceTimersByTime(10); });
    expect(result.current).toBe('Thinking');
  });

  it('keeps the call a step names with the step, so its progress changes with its text', () => {
    type Named = { text: string; toolCallId?: string; agent?: string };
    const hook = renderHook((p: Named) => useSteadyStep(p, true), {
      initialProps: { text: 'Running a command', toolCallId: 'call_a', agent: 'task:1' } as Named,
    });
    hook.rerender({ text: 'Fetching', toolCallId: 'call_b', agent: 'task:1' });
    expect(hook.result.current).toEqual({ text: 'Running a command', toolCallId: 'call_a', agent: 'task:1' });
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_DWELL_MS); });
    expect(hook.result.current).toEqual({ text: 'Fetching', toolCallId: 'call_b', agent: 'task:1' });
    // A newer call under the same words changes nothing on the line: its
    // progress is drawn at once.
    hook.rerender({ text: 'Fetching', toolCallId: 'call_c', agent: 'task:1' });
    expect(hook.result.current).toEqual({ text: 'Fetching', toolCallId: 'call_c', agent: 'task:1' });
  });

  it('never shows a quick turn between two calls', () => {
    const { result, rerender } = render('Searching');
    act(() => { vi.advanceTimersByTime(SUBAGENT_STEP_DWELL_MS); });
    rerender({ step: 'Thinking', steady: true, between: true });
    act(() => { vi.advanceTimersByTime(SUBAGENT_BETWEEN_GRACE_MS / 2); });
    rerender({ step: 'Fetching', steady: true, between: false });
    act(() => { vi.advanceTimersByTime(STATUS_HOLD_MS); });
    expect(result.current).toBe('Fetching');
  });

  describe('with its own timing and an idle step', () => {
    const timing: StepTiming = {
      hold: BOT_LIVE_STEP_HOLD_MS,
      dwell: BOT_LIVE_STEP_DWELL_MS,
      betweenGrace: BOT_LIVE_BETWEEN_GRACE_MS,
      linger: BOT_LIVE_STEP_LINGER_MS,
    };
    const IDLE: Step = { text: 'Working', idle: true };
    const work = (text: string): Step => ({ text });
    const renderStep = (given: Step, t: StepTiming = timing) =>
      renderHook((p: { given: Step }) => useSteadyStep(p.given, true, t), { initialProps: { given } });

    it('honours the timing it is given', () => {
      const { result, rerender } = renderStep(work('Searching'));
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_DWELL_MS); });
      rerender({ given: work('Fetching') });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_HOLD_MS - 10); });
      expect(result.current.text).toBe('Searching');
      act(() => { vi.advanceTimersByTime(10); });
      expect(result.current.text).toBe('Fetching');
    });

    it('never shows a call that returned within its hold', () => {
      const { result, rerender } = renderStep(IDLE);
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_DWELL_MS); });
      rerender({ given: work('Searching') });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_HOLD_MS - 10); });
      rerender({ given: IDLE });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_LINGER_MS * 2); });
      expect(result.current).toEqual(IDLE);
    });

    it('replaces an idle step there from the start after the hold alone', () => {
      // The clock is well past the dwell before mounting, so the wait measured
      // is the hold's: an idle step stamped at mount would add the dwell.
      act(() => { vi.advanceTimersByTime(60_000); });
      const { result, rerender } = renderStep(IDLE);
      rerender({ given: work('Searching') });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_HOLD_MS - 10); });
      expect(result.current.text).toBe('Working');
      act(() => { vi.advanceTimersByTime(10); });
      expect(result.current.text).toBe('Searching');
    });

    it('takes the line for an idle step after the linger', () => {
      const { result, rerender } = renderStep(work('Searching'));
      rerender({ given: IDLE });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_LINGER_MS - 10); });
      expect(result.current.text).toBe('Searching');
      act(() => { vi.advanceTimersByTime(10); });
      expect(result.current).toEqual(IDLE);
    });

    it('waits out the dwell left when it is longer than the linger', () => {
      const slow: StepTiming = { hold: 10, dwell: 3000, betweenGrace: 10, linger: 500 };
      const { result, rerender } = renderStep(work('Searching'), slow);
      rerender({ given: IDLE });
      act(() => { vi.advanceTimersByTime(2990); });
      expect(result.current.text).toBe('Searching');
      act(() => { vi.advanceTimersByTime(10); });
      expect(result.current.text).toBe('Working');
    });

    it('lets an idle step that took the line hold it for the dwell before the next step', () => {
      const { result, rerender } = renderStep(work('Searching'));
      rerender({ given: IDLE });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_LINGER_MS); });
      expect(result.current.text).toBe('Working');
      rerender({ given: work('Fetching') });
      act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_DWELL_MS - 10); });
      expect(result.current.text).toBe('Working');
      act(() => { vi.advanceTimersByTime(10); });
      expect(result.current.text).toBe('Fetching');
    });
  });
});
