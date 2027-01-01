/**
 * A transcript viewport for `useChatScroll` under jsdom, which has no layout:
 * its heights come from `content`, its scrolls are clamped as a browser clamps
 * them, and a test reports growth through the observer the hook made.
 */
import { act } from '@testing-library/react';
import { afterEach, beforeEach, vi } from 'vitest';

export const VIEW_H = 500;
const CONTENT_H = 2000;
export const content = { height: CONTENT_H };
/** The scroll offset of the transcript's end. */
export const end = () => content.height - VIEW_H;

export const measureViewport = (el: HTMLElement | null) => {
  if (!el) return;
  Object.defineProperty(el, 'clientHeight', { value: VIEW_H, configurable: true });
  Object.defineProperty(el, 'scrollHeight', { get: () => content.height, configurable: true });
};

export const viewport = () => document.querySelector<HTMLElement>('[data-radix-scroll-area-viewport]')!;

/** Clamped the way a browser clamps, so a request past the end lands on it. */
export function scrollTo(top: number) {
  const v = viewport();
  const clamped = Math.max(0, Math.min(top, end()));
  Object.defineProperty(v, 'scrollTop', { value: clamped, writable: true, configurable: true });
  v.dispatchEvent(new Event('scroll'));
}

let resize: (height: number) => void = () => {};

/** Report the content's height to the hook as it now stands. */
export function observe() {
  act(() => { resize(content.height); });
}

export function grow(by: number) {
  content.height += by;
  observe();
}

/** Long enough for any glide to land. */
export async function glide() {
  await act(async () => { vi.advanceTimersByTime(1000); });
}

/** Fake timers, scrolls and the resize observer, for each test of a describe. */
export function stubScrolling() {
  const OriginalRO = window.ResizeObserver;

  beforeEach(() => {
    content.height = CONTENT_H;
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
}
