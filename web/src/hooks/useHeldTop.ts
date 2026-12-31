import { useCallback } from 'react';

/** The least room kept between a centred panel and the window's edges. */
const EDGE = 16;

/** How much of the room left goes above it: a little less than half, so a
 *  panel that fills in as it loads has somewhere to grow. */
const ABOVE = 0.4;

/**
 * Where a centred panel's top edge goes. It opens just above the middle, and
 * from then on the top edge stays where it opened: what it holds may grow or
 * shrink, and only the bottom edge moves, so the title and whatever was just
 * pressed keep their place. It gives ground only when the panel would run past
 * the window.
 * `held` is where it was put last, null to place it afresh.
 */
export function heldTop(held: number | null, height: number, viewport: number): number {
  const top = held ?? (viewport - height) * ABOVE;
  return Math.max(EDGE, Math.min(top, viewport - EDGE - height));
}

/** Centred by a `translate(-50%, -50%)` that its entrance animates, so what is
 *  set is where its middle goes. */
function placeMiddle(el: HTMLElement, top: number, height: number) {
  el.style.top = `${top + height / 2}px`;
}

/**
 * A ref that keeps a panel centred by its transform on its `heldTop`: on
 * opening, on every change of its height, before that change paints, and
 * centred afresh when the window is resized. Not `enabled`, it does nothing.
 */
export function useHeldTop(enabled: boolean) {
  return useCallback((el: HTMLElement | null) => {
    if (!el || !enabled || typeof ResizeObserver === 'undefined') return;
    let held: number | null = null;
    const put = () => {
      const height = el.offsetHeight;
      if (!height) return;
      held = heldTop(held, height, window.innerHeight);
      placeMiddle(el, held, height);
    };
    const recentre = () => {
      held = null;
      put();
    };
    // Now too, not only once the observer answers: an entrance measured as the
    // panel mounts starts from where it stands.
    put();
    const watch = new ResizeObserver(put);
    watch.observe(el);
    window.addEventListener('resize', recentre);
    return () => {
      watch.disconnect();
      window.removeEventListener('resize', recentre);
    };
  }, [enabled]);
}
