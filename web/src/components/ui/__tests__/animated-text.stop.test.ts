import { beforeEach, describe, it, expect, vi } from 'vitest';
import { renderHook, act } from '@testing-library/react';

// framer's stop() runs one last tick at the wall clock before tearing down.
// This mock is the worst case of it: a chain older than its duration also
// completes inside stop(), and again on a second stop(), which framer 15 does
// not do. A clock the test advances by hand stands for a stalled main thread.
type Opts = { duration: number; onUpdate: (v: number) => void; onComplete: () => void };
let clock = 0;
const live = new Set<{ frame: () => void }>();
const starts: number[] = [];
vi.mock('@/lib/framer', () => ({
  animate: (from: number, to: number, opts: Opts) => {
    const createdAt = clock;
    starts.push(from);
    let finished = false;
    const controls = {
      // The frame that ends the chain in its own time.
      frame: () => {
        live.delete(controls);
        finished = true;
        opts.onUpdate(to);
        opts.onComplete();
      },
      stop: () => {
        live.delete(controls);
        const elapsed = (clock - createdAt) / 1000;
        if (finished || elapsed >= opts.duration) {
          finished = true;
          opts.onUpdate(to);
          opts.onComplete();
        } else {
          opts.onUpdate(from + (to - from) * (elapsed / opts.duration));
        }
      },
    };
    live.add(controls);
    return controls;
  },
}));

import { useAnimatedText } from '../animated-text';

const words = (n: number) => Array.from({ length: n }, (_, i) => `w${i}`).join(' ') + ' ';

describe('useAnimatedText chain ownership', () => {
  beforeEach(() => live.clear());

  it('a chain finished by its own stop() never starts a sibling', () => {
    const { result, rerender } = renderHook(({ text }) => useAnimatedText(text, { enabled: true }), {
      initialProps: { text: 'seed ' },
    });
    // Seconds between updates (a main thread stalled that long), more than a
    // snap's worth of text in each: the cleanup stop finishes the chain, then
    // the backlog snap stops it again after the target has moved on. That
    // second stop used to spawn a sibling chain aimed at the old target.
    let text = 'seed ';
    for (let i = 0; i < 6; i++) {
      clock += 3000;
      text += words(170); // ~740 chars, over CATCH_UP_CHARS
      act(() => rerender({ text }));
      expect(live.size).toBe(1);
    }
    expect(text.startsWith(result.current)).toBe(true);
  });

  it('keeps the progress made since the last frame when an update stops the chain', () => {
    const { result, rerender } = renderHook(({ text }) => useAnimatedText(text, { enabled: true }), {
      initialProps: { text: 'seed ' },
    });
    // No frame of the animation ever runs here, as when each one is late: all
    // the reveal has is the tick inside stop().
    let text = 'seed ';
    for (let i = 0; i < 20; i++) {
      text += words(4);
      act(() => rerender({ text }));
      clock += 200;
    }
    expect(starts.at(-1)).toBeGreaterThan(text.length / 2);
    expect(text.startsWith(result.current)).toBe(true);
  });

  it('shows the end of a reply whose last chain finishes inside its own stop()', () => {
    vi.useFakeTimers();
    try {
      const { result, rerender } = renderHook(({ text, enabled }) => useAnimatedText(text, { enabled }), {
        initialProps: { text: 'seed ', enabled: true },
      });
      const text = 'seed one two three';
      act(() => rerender({ text, enabled: true }));
      act(() => live.forEach((chain) => chain.frame()));
      expect(result.current).toBe('seed one two ');
      // The stream goes quiet, so the held word is released, and the turn
      // settles before any frame draws it.
      act(() => vi.advanceTimersByTime(3000));
      expect(live.size).toBe(1);
      clock += 3000;
      act(() => rerender({ text, enabled: false }));
      expect(result.current).toBe(text);
    } finally {
      vi.useRealTimers();
    }
  });

  it('shows what the last chain reached when an update only grows the word being held', () => {
    const { result, rerender } = renderHook(({ text }) => useAnimatedText(text, { enabled: true }), {
      initialProps: { text: 'seed ' },
    });
    act(() => rerender({ text: 'seed one two thr' }));
    clock += 3000;
    act(() => rerender({ text: 'seed one two three' }));
    expect(result.current).toBe('seed one two ');
  });

  it('types a text that replaced another, whatever the quiet release had started', () => {
    vi.useFakeTimers();
    try {
      const { result, rerender } = renderHook(({ text }) => useAnimatedText(text, { enabled: true }), {
        initialProps: { text: 'seed ab' },
      });
      act(() => vi.advanceTimersByTime(3000));
      expect(live.size).toBe(1);
      act(() => rerender({ text: 'other text here' }));
      // The old chain is gone and nothing of its text is left on screen.
      expect(live.size).toBe(1);
      expect(result.current).toBe('');
      act(() => live.forEach((chain) => chain.frame()));
      expect(result.current).toBe('other text ');
    } finally {
      vi.useRealTimers();
    }
  });

  it('keeps what is shown when only a line break before the end turns into a space', () => {
    const { result, rerender } = renderHook(({ text }) => useAnimatedText(text, { enabled: true }), {
      initialProps: { text: 'first line of a message\n' },
    });
    expect(result.current).toBe('first line of a message\n');
    act(() => rerender({ text: 'first line of a message and more' }));
    expect(result.current).toBe('first line of a message');
  });
});
