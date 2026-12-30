import { DURATION } from '@/lib/motion';
import { prefersReducedMotion } from '@/lib/reducedMotion';

/** The element the nav's sections scroll in (NavigationPanel). */
export const NAV_SCROLLER = '.nav-panel-scroll';

/**
 * Where a section's sticky header is held, and the scroll offset that puts it
 * at the top where it lies: `top` with its own rows scrolled past it, `foot`
 * with all of them still below the fold.
 */
export function headerPlace(header: HTMLElement, scroller: HTMLElement): { held: 'top' | 'foot' | null; offset: number } {
  const drawn = header.getBoundingClientRect().top;
  // Sticky keeps its place in the flow, so unsticking it moves only itself.
  header.style.position = 'static';
  const lies = header.getBoundingClientRect().top;
  header.style.position = '';
  return {
    held: lies < drawn - 1 ? 'top' : lies > drawn + 1 ? 'foot' : null,
    offset: scroller.scrollTop + lies - scroller.getBoundingClientRect().top,
  };
}

/** The scroll offset that centres `row` in the list. */
export function rowOffset(row: Element, scroller: HTMLElement): number {
  const box = row.getBoundingClientRect();
  return scroller.scrollTop + box.top - scroller.getBoundingClientRect().top - (scroller.clientHeight - box.height) / 2;
}

/** Past the travel, long enough for a fold under way (`SPRING_FOLD`) to land. */
const FOLLOW = DURATION.enter * 3;

let travelling: AbortController | null = null;

/**
 * Scrolls the list to `offset`, read again each frame: the folds around the
 * target may still be moving, which a native smooth scroll, fixing its end as
 * it starts, stops short of. `offset` answers null until its target is drawn.
 * The next travel, or the reader's own scroll, press or key, ends this one.
 */
export function travelTo(scroller: HTMLElement, offset: () => number | null): void {
  travelling?.abort();
  const travel = (travelling = new AbortController());
  for (const type of ['wheel', 'touchstart', 'pointerdown', 'keydown']) {
    scroller.addEventListener(type, () => travel.abort(), { passive: true, signal: travel.signal });
  }
  const from = scroller.scrollTop;
  const start = performance.now();
  const step = (now: number) => {
    if (travel.signal.aborted) return;
    const elapsed = (now - start) / 1000;
    const t = prefersReducedMotion() ? 1 : Math.min(1, Math.max(0, elapsed / DURATION.enter));
    const to = offset();
    if (to !== null) scroller.scrollTop = from + (to - from) * (1 - (1 - t) ** 3);
    if (elapsed < FOLLOW) requestAnimationFrame(step);
    else travel.abort();
  };
  requestAnimationFrame(step);
}
