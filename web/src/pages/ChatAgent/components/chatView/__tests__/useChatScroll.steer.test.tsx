/**
 * A steer, a message into the turn still running, takes the reader to the
 * turn's end. For a reader who asked the page to stay put that end is where
 * they are carried from, as the jump carries them: letting go there would
 * leave their message at the bottom edge and everything said to it under the
 * fold.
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

function Harness() {
  const api = useChatScroll({
    activeAgentId: 'main',
    messages: [{ id: 'a0' }],
    isActive: true,
    isActiveRef: { current: true },
    isLoadingHistory: false,
    historyLoadFailed: false,
    isStreaming: true,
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

function grow(by: number) {
  contentH += by;
  act(() => { resize(contentH); });
}

/** Long enough for any glide to land. */
async function glide() {
  await act(async () => { vi.advanceTimersByTime(1000); });
}

describe('a steer from a reader who stays put', () => {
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

  it('is carried with the reply from the end it takes them to', async () => {
    render(<Harness />);
    // Up in the turn, away from its end.
    act(() => {
      viewport().dispatchEvent(new Event('wheel'));
      scrollTo(800);
    });
    act(() => { resize(contentH); });
    expect(scroll.jumpPill.visible).toBe(true);

    act(() => { scroll.follow.rejoin('steer'); });
    await glide();
    expect(viewport().scrollTop).toBe(contentH - VIEW_H);

    // Their message, then the reply to it.
    grow(100);
    await glide();
    grow(400);
    await glide();
    expect(viewport().scrollTop).toBe(contentH - VIEW_H);
    expect(scroll.jumpPill.visible).toBe(false);
  });
});
