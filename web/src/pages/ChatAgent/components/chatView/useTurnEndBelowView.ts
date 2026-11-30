import { useEffect, useState, type Dispatch, type SetStateAction } from 'react';

/**
 * Whether the running turn's end is out of the reader's sight: past the bottom
 * of the view, or under the floating composer. The jump pill carries the
 * turn's live mark then, so a view left above a reply still arriving does not
 * read as a finished one, and only then, so the turn never shows two marks.
 * The end is the row the transcript's own live mark sits on, which tells
 * itself through the returned setter (TurnEndContext): the pill's mark is then
 * there exactly when the transcript's is, whatever keeps the turn running, and
 * follows it from one bubble to the next.
 */
export function useTurnEndBelowView(
  getScroller: () => HTMLElement | null,
  getComposer: () => HTMLElement | null,
): [below: boolean, setTurnEnd: Dispatch<SetStateAction<HTMLElement | null>>] {
  const [end, setEnd] = useState<HTMLElement | null>(null);
  const [below, setBelow] = useState(false);
  // No turn has no end to lose sight of, and the next one starts in view.
  if (!end && below) setBelow(false);
  useEffect(() => {
    const scroller = getScroller();
    if (!scroller || !end) return;
    const composer = getComposer();
    // The band under the composer is measured as it stands: a tray unfolding
    // or an input wrapping covers a row that was in view a moment before.
    let covered = -1;
    let io: IntersectionObserver | null = null;
    const watch = () => {
      const height = composer?.offsetHeight ?? 0;
      if (height === covered) return;
      covered = height;
      io?.disconnect();
      io = new IntersectionObserver(
        (entries) => setBelow(!entries[entries.length - 1].isIntersecting),
        { root: scroller, rootMargin: `0px 0px -${height}px 0px` },
      );
      io.observe(end);
    };
    watch();
    const ro = composer ? new ResizeObserver(watch) : null;
    if (composer) ro?.observe(composer);
    return () => {
      io?.disconnect();
      ro?.disconnect();
    };
  }, [getScroller, getComposer, end]);
  return [below, setEnd];
}
