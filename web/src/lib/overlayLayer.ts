import { useCallback, useEffect, type Ref, type RefCallback } from 'react';

/**
 * Where the page cannot draw: an area something above the page owns, such as
 * the desktop app's native view of the agent's browser, which no web layer can
 * draw over. Every web overlay counts here, and while one overlaps the area the
 * area's holder hears so and gets out of the way. Generic on purpose, so an
 * overlay knows nothing of what owns the area. An overlay elsewhere on the page,
 * a tooltip over the sidebar, costs nothing.
 *
 * Counted, so a menu opened from a dialog does not uncover the area when it
 * closes, and settled once per task, so an overlay that remounts in one commit
 * does not flick the area out and back.
 */

/** How to find where an overlay is drawn; null for one that covers wherever it is, as a modal does. */
type Measure = (() => DOMRect[]) | null;

const overlays = new Set<{ measure: Measure }>();
/** The areas held, the latest one counting: one view of the page at a time owns it. */
const areas: Element[] = [];
const listeners = new Set<() => void>();
let overlaid = false;
let settling = false;
let frame: number | null = null;

const intersects = (a: DOMRect, b: DOMRect) => a.left < b.right && b.left < a.right && a.top < b.bottom && b.top < a.bottom;

/**
 * Whether `node` is drawn at all. An overlay kept mounted while hidden, as a
 * draft composer in a chat that is not in front, has a rect of no size, which
 * would otherwise count as one about to be laid out. One hidden by
 * `visibility` draws nothing either, which `checkVisibility` checks only when
 * asked and not before Chrome 121; the computed value is inherited.
 */
export function rendered(node: Element): boolean {
  if (getComputedStyle(node).visibility !== 'visible') return false;
  if (typeof node.checkVisibility === 'function') return node.checkVisibility();
  for (let at: Element | null = node; at; at = at.parentElement) {
    if (getComputedStyle(at).display === 'none') return false;
  }
  return true;
}

/** The boxes `nodes` draw, leaving out any that is not drawn. */
export function boxesOf(nodes: Iterable<Element>): DOMRect[] {
  return Array.from(nodes).filter(rendered).map((node) => node.getBoundingClientRect());
}

function overlaps(measure: Measure, area: DOMRect): boolean {
  if (!measure) return true;
  // An overlay drawn with no size yet is about to be laid out somewhere, so it
  // counts until it is. One not drawn at all is measured as nothing.
  return measure().some((rect) => (rect.width === 0 && rect.height === 0) || intersects(rect, area));
}

function settle(): void {
  const area = areas.at(-1)?.getBoundingClientRect();
  const next = !!area && [...overlays].some(({ measure }) => overlaps(measure, area));
  if (next !== overlaid) {
    overlaid = next;
    for (const listener of [...listeners]) listener();
  }
  // A popover places itself after it mounts and a page scrolls under it, which
  // no event here hears, so while an area is held each open overlay is
  // measured once a frame.
  const moving = !!area && [...overlays].some(({ measure }) => measure !== null);
  if (moving && frame === null && typeof requestAnimationFrame === 'function') {
    frame = requestAnimationFrame(() => {
      frame = null;
      settle();
    });
  }
}

function changed(): void {
  if (settling) return;
  settling = true;
  queueMicrotask(() => {
    settling = false;
    settle();
  });
}

/** Holds `node` as an area overlays cannot draw over, until the returned call. */
export function holdArea(node: Element): () => void {
  areas.push(node);
  changed();
  let held = true;
  return () => {
    if (!held) return;
    held = false;
    areas.splice(areas.lastIndexOf(node), 1);
    changed();
  };
}

/** Whether an open overlay overlaps the held area now. */
export function isOverlaid(): boolean {
  return overlaid;
}

/** Heard on every change of `isOverlaid`. */
export function onOverlaid(listener: () => void): () => void {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}

/**
 * A modal whose element is `node`, covering the page wherever it is while it
 * is drawn: one left open in a view hidden from the page (a cached chat that
 * is not in front) covers nothing.
 */
export function holdModal(node: Element): () => void {
  return holdOverlay(() => (rendered(node) ? [new DOMRect(0, 0, window.innerWidth, window.innerHeight)] : []));
}

/** One overlay open; the returned call closes it, once. */
export function holdOverlay(measure: Measure): () => void {
  const entry = { measure };
  overlays.add(entry);
  changed();
  return () => {
    if (!overlays.delete(entry)) return;
    changed();
  };
}

/** Sets `ref` to `node`; the cleanup a callback ref returned, which React 19
 *  calls on detach in place of calling the ref with null. */
function setRef<T>(ref: Ref<T> | undefined, node: T | null): (() => void) | undefined {
  if (typeof ref === 'function') {
    const cleanup = ref(node);
    return typeof cleanup === 'function' ? cleanup : undefined;
  }
  if (ref) ref.current = node;
  return undefined;
}

/**
 * A ref for an overlay's own element, which counts while it is mounted, as
 * Radix content is only while open. `everywhere` for one that covers the page
 * wherever it is drawn: a modal's backdrop dims everything, and a native view
 * left bright above it would still take clicks.
 */
export function useOverlayRef<T extends Element>(theirs?: Ref<T>, everywhere = false): RefCallback<T> {
  return useCallback((node: T | null) => {
    const cleanup = setRef(theirs, node);
    if (!node) return undefined;
    const release = holdOverlay(everywhere ? null : () => boxesOf([node]));
    return () => {
      release();
      if (cleanup) cleanup();
      else setRef(theirs, null);
    };
  }, [theirs, everywhere]);
}

/** Counts a modal while `open`, wherever it is drawn. */
export function useModalOverlay(open = true): void {
  useEffect(() => (open ? holdOverlay(null) : undefined), [open]);
}
