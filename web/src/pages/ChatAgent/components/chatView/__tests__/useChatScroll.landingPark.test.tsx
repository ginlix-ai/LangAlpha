/**
 * A send's landing owns the view until it ends, so a reply that outgrows the
 * view under it cannot let a reader who stays put go there and then. When
 * nothing grows again afterwards (the reply landed whole, or the turn ended),
 * the end of the landing is the only moment left to offer them the jump. A
 * reply that outgrows it later lets them go without moving them.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, act } from '@testing-library/react';
import { scrollMemory } from '@/lib/scrollMemory';
import { useChatScroll } from '../useChatScroll';

const VIEW_H = 500;
let viewH = VIEW_H;
// Where the sent message sits in the transcript, and the scrollTop that pins
// it under the top of the view.
const SENT_AT = 1916;
const PINNED = SENT_AT - 16;
let contentH = 2000;
// The transcript's own height: the scroll height less the room the pin holds.
let ownH = 2000;

const measureViewport = (el: HTMLElement | null) => {
  if (!el) return;
  Object.defineProperty(el, 'clientHeight', { get: () => viewH, configurable: true });
  Object.defineProperty(el, 'scrollHeight', { get: () => contentH, configurable: true });
  el.getBoundingClientRect = () => ({ top: 0, height: VIEW_H }) as DOMRect;
};
const measureOwn = (el: HTMLElement | null) => {
  if (el) el.getBoundingClientRect = () => ({ top: -viewport().scrollTop, bottom: ownH - viewport().scrollTop, height: ownH }) as DOMRect;
};
const measureSent = (el: HTMLElement | null) => {
  if (el) el.getBoundingClientRect = () => ({ top: SENT_AT - viewport().scrollTop, height: 40 }) as DOMRect;
};

/** `composer` is the bottom padding, which only the composer's height sets. */
let resize: (height: number, composer?: number) => void = () => {};
let resizeView: () => void = () => {};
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
  const clamped = Math.max(0, Math.min(top, contentH - viewH));
  Object.defineProperty(v, 'scrollTop', { value: clamped, writable: true, configurable: true });
  v.dispatchEvent(new Event('scroll'));
}

describe('a reply that outgrows the view of a reader who stays put', () => {
  const OriginalRO = window.ResizeObserver;

  beforeEach(() => {
    contentH = 2000;
    ownH = 2000;
    viewH = VIEW_H;
    vi.useFakeTimers({ shouldAdvanceTime: true });
    HTMLElement.prototype.scrollTo = function (this: HTMLElement, opts?: unknown) {
      const top = (opts as { top?: number } | undefined)?.top;
      if (typeof top === 'number' && this === viewport()) scrollTo(top);
    } as HTMLElement['scrollTo'];
    window.ResizeObserver = class {
      run: () => void;
      constructor(cb: ResizeObserverCallback) {
        this.run = () => cb([], this as unknown as ResizeObserver);
        resize = (height, composer = 0) => cb([{
          contentRect: { height: height - composer },
          borderBoxSize: [{ blockSize: height }],
          contentBoxSize: [{ blockSize: height - composer }],
        } as unknown as ResizeObserverEntry], this as unknown as ResizeObserver);
      }
      observe(el: Element) {
        if (el === viewport()) resizeView = this.run;
      }
      unobserve() {}
      disconnect() {}
    } as unknown as typeof ResizeObserver;
  });
  afterEach(() => {
    window.ResizeObserver = OriginalRO;
    vi.useRealTimers();
  });

  it('offers the jump once the send has landed, with nothing growing after it', async () => {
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

  // A glide's frame comes ahead of the resize that says what grew, so growth
  // landing between the two must not move a reader that resize lets go.
  describe('between a resize and the next frame', () => {
    // A clock that also ran on real time could fit a second frame in ahead of
    // the resize, which a browser delivers in the first.
    beforeEach(() => { vi.useFakeTimers({ shouldAdvanceTime: false }); });

    const settled = async (own: number) => {
      const { rerender } = render(<Harness sent={false} isStreaming={false} />);
      act(() => { scrollTo(contentH - VIEW_H); });
      act(() => { resize(contentH); });
      act(() => { scroll.follow.rejoin('send'); });
      contentH = PINNED + VIEW_H;
      ownH = 2100;
      rerender(<Harness sent isStreaming />);
      act(() => { resize(ownH); });
      await act(async () => { vi.advanceTimersByTime(1000); });
      grow(own);
      act(() => { resize(ownH); });
      expect(viewport().scrollTop).toBe(PINNED);
    };
    const grow = (own: number) => {
      ownH = own;
      contentH = Math.max(own, PINNED + VIEW_H);
    };
    // One frame with `own` landed ahead of it, then the resize it ends with.
    const frameThenResize = async (own: number, composer = 0) => {
      grow(own);
      await act(async () => { vi.advanceTimersByTime(17); });
      act(() => { resize(own, composer); });
      await act(async () => { vi.advanceTimersByTime(1000); });
    };

    it('moves nothing when the reply outgrows the room', async () => {
      await settled(2300);
      await frameThenResize(2800);
      expect(viewport().scrollTop).toBe(PINNED);
      expect(scroll.jumpPill.visible).toBe(true);
      expect(scroll.parked).toBe(true);
    });

    it('moves nothing when a shorter view takes the end out of sight', async () => {
      await settled(2300);
      viewH = 300;
      await act(async () => { vi.advanceTimersByTime(17); });
      act(() => { resizeView(); });
      await act(async () => { vi.advanceTimersByTime(1000); });
      expect(viewport().scrollTop).toBe(PINNED);
      expect(scroll.jumpPill.visible).toBe(true);
      expect(scroll.parked).toBe(true);
    });

    it('carries the reader when it is the composer that grew', async () => {
      await settled(2390);
      await frameThenResize(2430, 40);
      expect(viewport().scrollTop).toBe(2430 - VIEW_H);
      expect(scroll.jumpPill.visible).toBe(false);
      expect(scroll.parked).toBe(false);
    });

    it('moves nothing when the reply outgrows the room right after the composer grew', async () => {
      await settled(2390);
      grow(2430);
      act(() => { resize(2430, 40); });
      await frameThenResize(2800, 40);
      expect(viewport().scrollTop).toBe(PINNED);
      expect(scroll.jumpPill.visible).toBe(true);
      expect(scroll.parked).toBe(true);
    });
  });
});
