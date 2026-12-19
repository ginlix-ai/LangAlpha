/**
 * A send's landing owns the view until it ends, so a reply that outgrows the
 * view under it cannot let a reader who stays put go there and then. When
 * nothing grows again afterwards (the reply landed whole, or the turn ended),
 * the end of the landing is the only moment left to offer them the jump.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, act } from '@testing-library/react';
import { scrollMemory } from '@/lib/scrollMemory';
import { useChatScroll } from '../useChatScroll';

const VIEW_H = 500;
// Where the sent message sits in the transcript, and the scrollTop that pins
// it under the top of the view.
const SENT_AT = 1916;
const PINNED = SENT_AT - 16;
let contentH = 2000;
// The transcript's own height: the scroll height less the room the pin holds.
let ownH = 2000;

const measureViewport = (el: HTMLElement | null) => {
  if (!el) return;
  Object.defineProperty(el, 'clientHeight', { value: VIEW_H, configurable: true });
  Object.defineProperty(el, 'scrollHeight', { get: () => contentH, configurable: true });
  el.getBoundingClientRect = () => ({ top: 0, height: VIEW_H }) as DOMRect;
};
const measureOwn = (el: HTMLElement | null) => {
  if (el) el.getBoundingClientRect = () => ({ top: -viewport().scrollTop, bottom: ownH - viewport().scrollTop, height: ownH }) as DOMRect;
};
const measureSent = (el: HTMLElement | null) => {
  if (el) el.getBoundingClientRect = () => ({ top: SENT_AT - viewport().scrollTop, height: 40 }) as DOMRect;
};

let resize: (height: number) => void = () => {};
let scroll: ReturnType<typeof useChatScroll>;

function Harness({ sent, isStreaming }: { sent: boolean; isStreaming: boolean }) {
  const api = useChatScroll({
    activeAgentId: 'main',
    messages: sent ? [{ id: 'u0' }, { id: 'a0' }, { id: 'u1' }] : [{ id: 'u0' }, { id: 'a0' }],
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
        <div ref={measureOwn}>
          <div data-transcript-content>
            <div data-message-role="user" data-message-id="u0" />
            <div data-message-role="assistant" data-message-id="a0" />
            {sent && <div data-message-role="user" data-message-id="u1" ref={measureSent} />}
          </div>
        </div>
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

describe('a reply that outgrows the view while the send is still landing', () => {
  const OriginalRO = window.ResizeObserver;

  beforeEach(() => {
    contentH = 2000;
    ownH = 2000;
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

  it('offers the jump once the landing ends, with nothing growing after it', async () => {
    const { rerender } = render(<Harness sent={false} isStreaming={false} />);
    act(() => { scrollTo(contentH - VIEW_H); });
    act(() => { resize(contentH); });

    act(() => { scroll.follow.rejoin('send'); });
    // The message renders with the room the pin holds under it, and the
    // landing sets off for it.
    contentH = PINNED + VIEW_H;
    rerender(<Harness sent isStreaming />);
    act(() => { resize(contentH); });
    await act(async () => { vi.advanceTimersByTime(50); });

    // The whole reply, and the end of its turn, inside the landing.
    contentH = 3200;
    ownH = 3200;
    act(() => { resize(contentH); });
    rerender(<Harness sent isStreaming={false} />);
    expect(scroll.jumpPill.visible).toBe(false);

    await act(async () => { vi.advanceTimersByTime(1000); });
    expect(viewport().scrollTop).toBe(PINNED);
    expect(scroll.jumpPill.visible).toBe(true);
    expect(scroll.parked).toBe(true);
    // Nothing scrolled, so the thread's memory is told here that the reader
    // is no longer at the end: a view rebuilt later opens where they were.
    expect(scrollMemory.get('thread:t1')).toBe(PINNED);
  });

  it('leaves the jump closed when the whole reply landed inside the room', async () => {
    const { rerender } = render(<Harness sent={false} isStreaming={false} />);
    act(() => { scrollTo(contentH - VIEW_H); });
    act(() => { resize(contentH); });

    act(() => { scroll.follow.rejoin('send'); });
    contentH = PINNED + VIEW_H;
    rerender(<Harness sent isStreaming />);
    act(() => { resize(contentH); });
    await act(async () => { vi.advanceTimersByTime(50); });

    // The reply ends short of the room's bottom: the rest of the scroll
    // height is blank room, not reply.
    ownH = PINNED + VIEW_H - 60;
    act(() => { resize(contentH); });
    rerender(<Harness sent isStreaming={false} />);

    await act(async () => { vi.advanceTimersByTime(1000); });
    expect(viewport().scrollTop).toBe(PINNED);
    expect(scroll.jumpPill.visible).toBe(false);
    expect(scroll.parked).toBe(false);
  });
});
