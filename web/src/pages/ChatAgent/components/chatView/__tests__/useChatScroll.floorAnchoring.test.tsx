/**
 * History rewrapping shorter above a pinned message (a wider window) is held
 * in place by the browser's scroll anchoring, whose scroll event can arrive
 * before the observer reports the new layout. The pinned turn's floor still
 * holds the scroll height where the old layout put it then, so judged as it
 * stands, the view moving up reads as the reader leaving the end.
 */
import React from 'react';
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { render, act } from '@testing-library/react';
import { useChatScroll } from '../useChatScroll';

const VIEW_H = 500;
const SENT_AT = 1916;
const PINNED = SENT_AT - 16;
const SHRUNK = 240;
// Where the sent message sits, and the transcript's own height.
let sentAt = SENT_AT;
let ownH = 2000;

const floorEl = () => document.querySelector<HTMLElement>('[data-floor]');
const floorPx = () => parseFloat(floorEl()?.style.minHeight || '0') || 0;
const scrollHeight = () => Math.max(ownH, floorPx());

const measureViewport = (el: HTMLElement | null) => {
  if (!el) return;
  Object.defineProperty(el, 'clientHeight', { value: VIEW_H, configurable: true });
  Object.defineProperty(el, 'scrollHeight', { get: scrollHeight, configurable: true });
  el.getBoundingClientRect = () => ({ top: 0, height: VIEW_H }) as DOMRect;
};
const measureOwn = (el: HTMLElement | null) => {
  if (el) el.getBoundingClientRect = () => ({ top: -viewport().scrollTop, bottom: ownH - viewport().scrollTop, height: ownH }) as DOMRect;
};
const measureSent = (el: HTMLElement | null) => {
  if (el) el.getBoundingClientRect = () => ({ top: sentAt - viewport().scrollTop, height: 40 }) as DOMRect;
};

let resize: () => void = () => {};
let scroll: ReturnType<typeof useChatScroll>;

function Harness({ sent, isStreaming }: { sent: boolean; isStreaming: boolean }) {
  const api = useChatScroll({
    activeAgentId: 'main',
    messages: sent ? [{ id: 'u0' }, { id: 'a0' }, { id: 'u1' }, { id: 'a1' }] : [{ id: 'u0' }, { id: 'a0' }],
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
        <div data-floor ref={api.transcriptFloorRef}>
          <div ref={measureOwn}>
            <div data-transcript-content>
              <div data-message-role="user" data-message-id="u0" />
              <div data-message-role="assistant" data-message-id="a0" />
              {sent && <div data-message-role="user" data-message-id="u1" ref={measureSent} />}
            </div>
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
  const clamped = Math.max(0, Math.min(top, scrollHeight() - VIEW_H));
  Object.defineProperty(v, 'scrollTop', { value: clamped, writable: true, configurable: true });
  v.dispatchEvent(new Event('scroll'));
}

describe('history rewrapping shorter above a pinned message', () => {
  const OriginalRO = window.ResizeObserver;

  beforeEach(() => {
    sentAt = SENT_AT;
    ownH = 2000;
    vi.useFakeTimers({ shouldAdvanceTime: true });
    HTMLElement.prototype.scrollTo = function (this: HTMLElement, opts?: unknown) {
      const top = (opts as { top?: number } | undefined)?.top;
      if (typeof top === 'number' && this === viewport()) scrollTo(top);
    } as HTMLElement['scrollTo'];
    window.ResizeObserver = class {
      constructor(cb: ResizeObserverCallback) {
        resize = () => cb([{ contentRect: { height: ownH } } as ResizeObserverEntry], this as unknown as ResizeObserver);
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

  it('keeps the reader at the end when anchoring scrolls before the observer runs', async () => {
    const { rerender } = render(<Harness sent={false} isStreaming={false} />);
    act(() => { scrollTo(ownH - VIEW_H); });
    act(() => { resize(); });

    // A send whose reply fits in the room the pin holds under it.
    act(() => { scroll.follow.rejoin('send'); });
    rerender(<Harness sent isStreaming />);
    act(() => { resize(); });
    await act(async () => { vi.advanceTimersByTime(50); });
    ownH = SENT_AT + 200;
    act(() => { resize(); });
    rerender(<Harness sent isStreaming={false} />);
    await act(async () => { vi.advanceTimersByTime(1000); });
    expect(viewport().scrollTop).toBe(PINNED);
    expect(floorPx()).toBe(PINNED + VIEW_H);
    expect(scroll.jumpPill.visible).toBe(false);

    // The history above loses lines, and anchoring holds the message in place
    // with a scroll that arrives ahead of the observer.
    sentAt -= SHRUNK;
    ownH -= SHRUNK;
    act(() => { scrollTo(PINNED - SHRUNK); });
    act(() => { resize(); });
    await act(async () => { vi.advanceTimersByTime(1000); });

    expect(viewport().scrollTop).toBe(PINNED - SHRUNK);
    expect(floorPx()).toBe(PINNED - SHRUNK + VIEW_H);
    expect(scroll.jumpPill.visible).toBe(false);
    expect(scroll.parked).toBe(false);
  });
});
