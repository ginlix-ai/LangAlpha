import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { PACED_BASE_CPS, PACED_DRAIN_SECONDS, usePacedText } from '../usePacedText';

const LONG = 'word '.repeat(600).trim(); // 2999 chars, well past the base rate's reach in the cap

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'setTimeout', 'clearTimeout', 'performance', 'Date'] });
});
afterEach(() => {
  vi.useRealTimers();
});

const advance = (ms: number) => act(() => { vi.advanceTimersByTime(ms); });

describe('usePacedText', () => {
  it('releases a burst from empty and finishes within the drain cap', () => {
    const { result } = renderHook(({ text }) => usePacedText(text, true), { initialProps: { text: LONG } });
    expect(result.current).toBe('');
    advance(500);
    const early = result.current.length;
    expect(early).toBeGreaterThan(0);
    expect(early).toBeLessThan(LONG.length);
    expect(LONG.startsWith(result.current)).toBe(true);
    advance(PACED_DRAIN_SECONDS * 1000 - 500 + 100);
    expect(result.current).toBe(LONG);
  });

  it('keeps the base rate for a short message', () => {
    const text = 'a'.repeat(100);
    const { result } = renderHook(() => usePacedText(text, true));
    advance(250);
    expect(result.current.length).toBeGreaterThanOrEqual(PACED_BASE_CPS * 0.25 - 10);
    expect(result.current.length).toBeLessThan(100);
    advance(400);
    expect(result.current).toBe(text);
  });

  it('holds the first character back for the delay, then paces at the rate given', () => {
    const text = 'a'.repeat(260);
    const { result } = renderHook(() => usePacedText(text, true, { baseCps: 260, drainSeconds: 1.2, delayMs: 180 }));
    advance(160);
    expect(result.current).toBe('');
    advance(140);
    expect(result.current.length).toBeGreaterThan(0);
    expect(result.current.length).toBeLessThanOrEqual(40);
    advance(1000);
    expect(result.current).toBe(text);
  });

  it('drains a burst within the deadline given', () => {
    const { result } = renderHook(() => usePacedText(LONG, true, { baseCps: 260, drainSeconds: 1.2 }));
    advance(600);
    expect(result.current.length).toBeLessThan(LONG.length);
    advance(700);
    expect(result.current).toBe(LONG);
  });

  it('shows a message that mounts settled in full at once', () => {
    const { result, rerender } = renderHook(({ active }) => usePacedText(LONG, active), { initialProps: { active: false } });
    expect(result.current).toBe(LONG);
    // The decision is made at mount: a later flip changes nothing.
    rerender({ active: true });
    expect(result.current).toBe(LONG);
  });

  it('keeps pacing when the live flag drops after mount', () => {
    const { result, rerender } = renderHook(({ active }) => usePacedText(LONG, active), { initialProps: { active: true } });
    rerender({ active: false });
    expect(result.current).toBe('');
    advance(3000);
    expect(result.current).toBe(LONG);
  });

  it('never holds back text that streams slower than the base rate', () => {
    let text = '';
    const { result, rerender } = renderHook(({ t }) => usePacedText(t, true), { initialProps: { t: text } });
    for (let i = 0; i < 20; i++) {
      text += 'x'.repeat(5); // 5 chars per 100ms = 50 cps
      rerender({ t: text });
      advance(100);
      // At most the chars that arrived within the last tick are pending.
      expect(text.length - result.current.length).toBeLessThanOrEqual(1);
    }
    advance(100);
    expect(result.current).toBe(text);
  });

  it('follows text that changes without extending the released prefix', () => {
    const { result, rerender } = renderHook(({ t }) => usePacedText(t, true), { initialProps: { t: LONG } });
    advance(500);
    const at = result.current.length;
    expect(at).toBeGreaterThan(0);
    const rewritten = 'different '.repeat(300);
    rerender({ t: rewritten });
    // Continues from where it was, on the new text, not from zero.
    expect(result.current.length).toBeGreaterThanOrEqual(at);
    expect(rewritten.startsWith(result.current)).toBe(true);
    advance(3000);
    expect(result.current).toBe(rewritten);
  });

  it('releases the rest when the tab is hidden', () => {
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    try {
      const { result } = renderHook(() => usePacedText(LONG, true));
      advance(100);
      expect(result.current).toBe(LONG);
    } finally {
      hidden.mockRestore();
    }
  });

  it('a late timer releases more instead of stalling', () => {
    const { result } = renderHook(() => usePacedText(LONG, true));
    // One tick that arrives 10s after the last, as a throttled timer does.
    const start = performance.now();
    const now = vi.spyOn(performance, 'now').mockReturnValue(start + 10_000);
    try {
      advance(40);
      expect(result.current).toBe(LONG);
    } finally {
      now.mockRestore();
    }
  });

  it('keeps releasing while text arrives faster than it ticks', () => {
    const { result, rerender } = renderHook(({ text }) => usePacedText(text, true), { initialProps: { text: '' } });
    const seen: number[] = [];
    // 500 characters, five every 20ms, as a model writing the call a piece at a time.
    for (let n = 5; n <= 500; n += 5) {
      rerender({ text: 'a'.repeat(n) });
      advance(20);
      seen.push(result.current.length);
    }
    expect(seen[seen.length - 1]).toBeGreaterThan(300);
    expect(seen.every((len, i) => i === 0 || len >= seen[i - 1])).toBe(true);
    advance(PACED_DRAIN_SECONDS * 1000);
    expect(result.current).toBe('a'.repeat(500));
  });

  it('lowers what is released when text is taken back, so regrowth types on', () => {
    const { result, rerender } = renderHook(({ text }) => usePacedText(text, true), { initialProps: { text: 'a'.repeat(100) } });
    advance(PACED_DRAIN_SECONDS * 1000);
    expect(result.current.length).toBe(100);
    rerender({ text: 'b'.repeat(5) });
    expect(result.current).toBe('bbbbb');
    rerender({ text: 'b'.repeat(120) });
    expect(result.current.length).toBeLessThanOrEqual(5);
  });

  it('releases at once what arrives while the page is unseen', () => {
    const { result, rerender } = renderHook(({ text }) => usePacedText(text, true), { initialProps: { text: 'a'.repeat(6) } });
    advance(500);
    expect(result.current.length).toBe(6);
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true);
    try {
      rerender({ text: 'a'.repeat(906) });
      expect(result.current.length).toBe(906);
    } finally {
      hidden.mockRestore();
    }
  });
});
