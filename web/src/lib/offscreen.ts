/**
 * Marks the boxes out of view, for base.css to end inheritance at.
 *
 * A modal menu or dialog blocks the page by setting `pointer-events: none` on
 * the body, which every element inherits, so each open and close restyled the
 * whole transcript and every sidebar row. Nothing can point at a box out of
 * view, so there the property need not arrive. One that scrolls into view
 * under an open menu loses its mark a frame or two later and inherits the block.
 */
const OFFSCREEN = 'data-offscreen';

let observer: IntersectionObserver | null = null;

/** A callback ref for a box that repeats down a scroller: a message, a sidebar section. */
export function trackOffscreen(node: Element | null): (() => void) | undefined {
  if (!node || typeof IntersectionObserver === 'undefined') return undefined;
  observer ??= new IntersectionObserver((entries) => {
    for (const { target, isIntersecting } of entries) target.toggleAttribute(OFFSCREEN, !isIntersecting);
  });
  const watching = observer;
  watching.observe(node);
  return () => watching.unobserve(node);
}
