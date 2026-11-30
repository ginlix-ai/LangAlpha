import { useEffect, useState } from 'react';
import { composerHeight } from '../../utils/scrollDom';

/** The row a running turn ends on, where its live mark sits (MessageBubble). */
export const TURN_END_ATTR = 'data-turn-end';

/**
 * Whether the running turn's end is out of the reader's sight: past the bottom
 * of the view, or under the floating composer. The jump pill carries the
 * turn's live mark then, so a view left above a reply still arriving does not
 * read as a finished one, and only then, so the turn never shows two marks.
 * `tail` names the bubble the turn ends on, which changes as the turn moves on.
 */
export function useTurnEndBelowView(
  getScroller: () => HTMLElement | null,
  watch: boolean,
  tail: string | undefined,
): boolean {
  const [belowFor, setBelowFor] = useState<string | null>(null);
  const key = tail ?? '';
  useEffect(() => {
    if (!watch || typeof IntersectionObserver === 'undefined') return;
    const scroller = getScroller();
    const end = scroller?.querySelector(`[${TURN_END_ATTR}]`);
    if (!scroller || !end) return;
    const io = new IntersectionObserver(
      ([entry]) => setBelowFor(entry?.isIntersecting ? null : key),
      { root: scroller, rootMargin: `0px 0px -${composerHeight(scroller)}px 0px` },
    );
    io.observe(end);
    return () => io.disconnect();
  }, [getScroller, watch, key]);
  return watch && belowFor === key;
}
