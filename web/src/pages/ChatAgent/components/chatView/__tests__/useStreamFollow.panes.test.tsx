/**
 * The market and side chat panes' follow, with no thread memory of its own:
 * where the reader is when the transcript changes under them.
 */
import { useState } from 'react';
import { act, render } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useStreamFollow } from '../transcriptFollow';

const VIEW_H = 500;
let viewH = VIEW_H;
let layout: Record<string, number> = {};
let contentH = 2000;
let resized: () => void = () => {};
let follow: ReturnType<typeof useStreamFollow>;
let box: HTMLElement;

const PAGE = { a: 0, b: 1000 };
const OLDER_H = 800;

function Pane({ loading = false, view = 't1', live = false }: { loading?: boolean; view?: string; live?: boolean }) {
  const [scroller, setScroller] = useState<HTMLElement | null>(null);
  const [content, setContent] = useState<HTMLElement | null>(null);
  follow = useStreamFollow(scroller, content, { live, loading, view });
  return (
    <div ref={(el) => {
      if (!el || el === box) return;
      box = el;
      Object.defineProperty(el, 'clientHeight', { get: () => viewH, configurable: true });
      Object.defineProperty(el, 'scrollHeight', { get: () => (viewH ? contentH : 0), configurable: true });
      setScroller(el);
    }}>
      <div ref={setContent}>
        {['a', 'b'].map((id) => (
          <div key={id} data-message-id={id} ref={(el) => {
            if (el) el.getBoundingClientRect = () => ({ top: layout[id] - box.scrollTop }) as DOMRect;
          }} />
        ))}
      </div>
    </div>
  );
}

const viewTop = (id: string) => layout[id] - box.scrollTop;
function scrollTo(top: number) {
  const clamped = Math.max(0, Math.min(top, contentH - viewH));
  Object.defineProperty(box, 'scrollTop', { value: clamped, writable: true, configurable: true });
  box.dispatchEvent(new Event('scroll'));
}
function readerScrollsTo(top: number) {
  box.dispatchEvent(new Event('wheel'));
  scrollTo(top);
}
function olderPage() {
  layout = { a: PAGE.a + OLDER_H, b: PAGE.b + OLDER_H };
  contentH = 2000 + OLDER_H;
}

describe('useStreamFollow in a pane', () => {
  const OriginalRO = window.ResizeObserver;
  beforeEach(() => {
    viewH = VIEW_H;
    contentH = 2000;
    layout = { ...PAGE };
    window.ResizeObserver = class {
      constructor(private cb: ResizeObserverCallback) {}
      observe(el: Element) {
        if (el === box) return;
        resized = () => this.cb([{ contentRect: { height: viewH ? contentH : 0 } } as ResizeObserverEntry], this as unknown as ResizeObserver);
      }
      unobserve() {}
      disconnect() {}
    } as unknown as typeof ResizeObserver;
    vi.useFakeTimers({ shouldAdvanceTime: true });
    HTMLElement.prototype.scrollTo = function (this: HTMLElement, opts?: unknown) {
      scrollTo((opts as { top: number }).top);
    } as HTMLElement['scrollTo'];
  });
  afterEach(() => {
    vi.useRealTimers();
    window.ResizeObserver = OriginalRO;
  });
  const settle = () => act(async () => { vi.advanceTimersByTime(2000); });

  it.each([['mid-thread', 1050], ['at the end', 1500]])('puts back a reader %s after a page landed while the pane was hidden', async (_where, top) => {
    render(<Pane />);
    await settle();
    act(() => { readerScrollsTo(top); });

    viewH = 0;
    act(() => { resized(); follow.holdPlace(2, olderPage); });
    viewH = VIEW_H;
    act(() => { resized(); });

    expect(viewTop('b')).toBe(PAGE.b - top);
  });

  it('puts the reader back on their message when a reload starts the transcript further back', async () => {
    const { rerender } = render(<Pane />);
    await settle();
    act(() => { readerScrollsTo(1050); });

    rerender(<Pane loading />);
    olderPage();
    rerender(<Pane />);

    expect(viewTop('b')).toBe(-50);
  });

  it('follows a reply sent right after a page landed above a reader at the end', async () => {
    const { rerender } = render(<Pane />);
    await settle();
    act(() => { resized(); });
    act(() => { follow.holdPlace(2, olderPage); });
    rerender(<Pane live />);

    contentH += 600;
    act(() => { resized(); });
    await settle();
    expect(box.scrollTop).toBe(contentH - VIEW_H);
  });

  it('keeps a new transcript held when the last one\'s hold runs out', async () => {
    const { rerender } = render(<Pane />);
    await act(async () => { vi.advanceTimersByTime(1000); });
    rerender(<Pane view="t2" />);
    await act(async () => { vi.advanceTimersByTime(1000); });

    // Late layout, still inside the second transcript's own hold.
    contentH = 2400;
    act(() => { resized(); });
    expect(box.scrollTop).toBe(contentH - VIEW_H);
  });
});
