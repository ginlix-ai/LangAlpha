/**
 * A reader who stays put and goes up into the history mid-turn has left on
 * their own. The turn ending below them is not the follow letting go: they
 * are not held where the turn put them, so nothing reads them as parked.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, act } from '@testing-library/react';
import { useChatScroll } from '../useChatScroll';

const VIEW_H = 500;
let contentH = 2000;

const measureViewport = (el: HTMLElement | null) => {
  if (!el) return;
  Object.defineProperty(el, 'clientHeight', { value: VIEW_H, configurable: true });
  Object.defineProperty(el, 'scrollHeight', { get: () => contentH, configurable: true });
};

let resize: (height: number) => void = () => {};
let scroll: ReturnType<typeof useChatScroll>;

function Harness({ isStreaming }: { isStreaming: boolean }) {
  const api = useChatScroll({
    activeAgentId: 'main',
    messages: [{ id: 'a0' }],
    isActive: true,
    isActiveRef: { current: true },
    isLoadingHistory: false,
    historyLoadFailed: false,
    isStreaming,
    currentThreadId: 't1',
    threadId: 't1',
    stayPut: true,
  });
  React.useEffect(() => { scroll = api; });
  return (
    <div ref={api.scrollAreaRef}>
      <div data-radix-scroll-area-viewport ref={measureViewport}>
        <div data-message-id="a0" />
      </div>
    </div>
  );
}

const viewport = () => document.querySelector<HTMLElement>('[data-radix-scroll-area-viewport]')!;

/** Clamped the way a browser clamps, so a request past the end lands on it. */
function scrollTo(top: number) {
  const v = viewport();
  const clamped = Math.max(0, Math.min(top, contentH - VIEW_H));
  Object.defineProperty(v, 'scrollTop', { value: clamped, writable: true, configurable: true });
  v.dispatchEvent(new Event('scroll'));
}

describe('a reader who stays put and scrolls up into the history mid-turn', () => {
  const OriginalRO = window.ResizeObserver;

  beforeEach(() => {
    contentH = 2000;
    vi.useFakeTimers({ shouldAdvanceTime: true });
    HTMLElement.prototype.scrollTo = function (this: HTMLElement, opts?: unknown) {
      const top = (opts as { top?: number } | undefined)?.top;
      if (typeof top === 'number' && this === viewport()) scrollTo(top);
    } as HTMLElement['scrollTo'];
    window.ResizeObserver = class {
      constructor(cb: ResizeObserverCallback) {
        resize = (height) => cb([{ contentRect: { height } } as ResizeObserverEntry], this as unknown as ResizeObserver);
      }
      observe() {}
      unobserve() {}
      disconnect() {}
    } as unknown as typeof ResizeObserver;
  });
  afterEach(() => {
    window.ResizeObserver = OriginalRO;
    vi.useRealTimers();
  });

  it('is not read as parked when the turn ends below them', async () => {
    const { rerender } = render(<Harness isStreaming />);
    act(() => { scrollTo(contentH - VIEW_H); });
    act(() => { resize(contentH); });
    // Their send claims the view, its pin finds no message to land on, and
    // they leave for the history.
    act(() => { scroll.follow.rejoin('send'); });
    await act(async () => { vi.advanceTimersByTime(3000); });
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(400);
    });
    expect(scroll.jumpPill.visible).toBe(true);
    expect(scroll.parked).toBe(false);

    rerender(<Harness isStreaming={false} />);
    expect(viewport().scrollTop).toBe(400);
    expect(scroll.jumpPill.visible).toBe(true);
    expect(scroll.parked).toBe(false);
  });

  // The reply outgrew the view while they were away, so the follow never let
  // go of them. Coming back to its end is the request the jump is.
  it('is carried from the end they scroll back to', async () => {
    render(<Harness isStreaming />);
    act(() => { scrollTo(contentH - VIEW_H); });
    act(() => { resize(contentH); });
    act(() => { scroll.follow.rejoin('send'); });
    await act(async () => { vi.advanceTimersByTime(3000); });
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(400);
    });
    contentH += 600;
    act(() => { resize(contentH); });

    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(contentH - VIEW_H);
    });
    expect(scroll.jumpPill.visible).toBe(false);
    contentH += 300;
    act(() => { resize(contentH); });
    await act(async () => { vi.advanceTimersByTime(1000); });
    expect(viewport().scrollTop).toBe(contentH - VIEW_H);
    expect(scroll.jumpPill.visible).toBe(false);
  });
});
