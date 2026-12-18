/**
 * An older page joined on above holds what was on screen in place, however
 * late the draw that shows it comes after the read settles; a read that
 * joined nothing leaves nothing to hold for a later draw.
 */
import { describe, expect, it, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useGroupChatScroll } from '../useGroupChatScroll';

function scroller() {
  const box = { height: 2000, top: 100 };
  const el = document.createElement('div');
  Object.defineProperty(el, 'scrollHeight', { get: () => box.height, configurable: true });
  Object.defineProperty(el, 'clientHeight', { get: () => 600, configurable: true });
  Object.defineProperty(el, 'scrollTop', { get: () => box.top, set: (v: number) => { box.top = v; }, configurable: true });
  el.scrollTo = vi.fn() as never;
  return { el, box };
}

function setup(joined: boolean) {
  const { el, box } = scroller();
  let settle!: (v: boolean) => void;
  const loadOlder = vi.fn(() => new Promise<boolean>((r) => { settle = r; }));
  const props = { firstKey: 'p2', loadingOlder: false };
  const scrollRef = { current: el };
  const contentRef = { current: null };
  const view = renderHook((p: typeof props) => useGroupChatScroll({
    scrollRef, contentRef, firstKey: p.firstKey, lastKey: 'p9', lastMine: false,
    count: 10, hasMore: true, loadingOlder: p.loadingOlder, loadOlder, active: false,
  }), { initialProps: props });
  // Opened at the bottom; then scrolled near the top.
  box.top = 100;
  act(() => view.result.current.onScroll());
  expect(loadOlder).toHaveBeenCalledTimes(1);
  view.rerender({ firstKey: 'p2', loadingOlder: true });
  return { ...view, box, settle: (v = joined) => act(async () => settle(v)) };
}

describe('useGroupChatScroll: an older page', () => {
  it('holds the place for a page drawn after its read settled', async () => {
    const { rerender, box, settle } = setup(true);
    await settle();
    // The read is over before the cache's draw brings the page.
    rerender({ firstKey: 'p2', loadingOlder: false });
    box.height = 3000;
    rerender({ firstKey: 'p0', loadingOlder: false });
    // 1900 from the bottom before, 1900 from the bottom after.
    expect(box.top).toBe(1100);
  });

  it('holds nothing for a later draw when the read joined nothing', async () => {
    const { rerender, box, settle } = setup(false);
    await settle();
    rerender({ firstKey: 'p2', loadingOlder: false });
    box.height = 3000;
    box.top = 400;
    // A window read anew changes the first message, with no page read before it.
    rerender({ firstKey: 'p7', loadingOlder: false });
    expect(box.top).toBe(400);
  });
});
