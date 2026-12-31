import { useCallback, useEffect, useRef } from 'react';
import { scrollParent } from '@/pages/ChatAgent/components/viewers/comments/scrollParent';

/** How far outside the view a row is made ready, so a scroll never reaches one that isn't. */
const MARGIN = '1500px 0px';

/** Watches a row, and calls `onNear` when it is near the view. Returns the way to stop. */
export type WatchRow = (el: HTMLElement, onNear: () => void) => () => void;

/** One observer for all the rows of a list. */
export function useNearRows(): WatchRow {
  const observer = useRef<IntersectionObserver | null>(null);
  const near = useRef(new WeakMap<Element, () => void>());

  useEffect(() => () => {
    observer.current?.disconnect();
    observer.current = null;
  }, []);

  return useCallback((el, onNear) => {
    near.current.set(el, onNear);
    // Its margin counts only from the element that scrolls, so it is made with the first row.
    observer.current ??= new IntersectionObserver((seen) => {
      for (const e of seen) if (e.isIntersecting) near.current.get(e.target)?.();
    }, { root: scrollParent(el), rootMargin: MARGIN });
    const watching = observer.current;
    watching.observe(el);
    return () => watching.unobserve(el);
  }, []);
}
