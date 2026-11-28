/**
 * Boxes drawn on a picture: an image, or a PDF's pages. A box is saved as
 * fractions of the surface it is on, so it lands in the same place at any
 * zoom, and is a spot like a Markdown block is: an element the page lays on
 * the surface (`.comment-region`), which the layer outlines, lists as a part
 * and takes out again as it does any other spot. The elements hold nothing
 * the viewer draws; they only mark where each box is.
 */
import type { ArtifactCommentAnchor, ArtifactCommentRegionBox, RegionAnchor } from '@/types/artifacts';
import { MAX_REGION_BOXES } from '../../html/pageProtocol';
import { laidMarks, markValue } from '../spotKit';
import type { Edges, Found, SpotPicker, SpotStrategy } from '../spotStrategy';

/** What a box is drawn on, and the PDF page it is, if any. */
export interface Surface {
  el: HTMLElement;
  page?: number;
}

export interface RegionSurfaces {
  /** The surface under (x, y), in client coordinates. */
  at(x: number, y: number): Surface | null;
  /** The surface boxes on `page` (none on an image) sit on, or the element they wait in until it is laid out; null where there is no such page. */
  of(page: number | undefined): Surface | { parked: Element } | null;
  /** Whether a click drops a point, besides a drag drawing a box. */
  points: boolean;
  /**
   * The block of a surface's own content at (x, y), in client coordinates,
   * where the surface reads any (a PDF page's paragraphs, tables and
   * charts): a click picks it whole, as a box with the words inside it,
   * `quote`, empty where it holds none.
   */
  blockAt?(x: number, y: number): { surface: Surface; edges: Edges; quote: string } | null;
}

/** The least a box is across, in pixels: a shorter drag is a slip, not a box. */
const MIN_BOX_PX = 6;

const round3 = (n: number) => Math.round(n * 1000) / 1000;
/** A box's side, never rounded to nothing: on a surface over 12,000px a 6px side would be, and a box of no width is no box. */
const side = (n: number) => Math.max(0.001, round3(n));
const clamp01 = (n: number) => Math.min(1, Math.max(0, n));

/** How far a block's box may move between two reads of its page (a zoom redraws it, and its ink lands a pixel off) and still be the one already marked. */
const SAME_BLOCK = 0.004;

function sameBlock(a: ArtifactCommentRegionBox, b: ArtifactCommentRegionBox): boolean {
  return (a.page ?? 0) === (b.page ?? 0) && b.w > 0
    && (['x', 'y', 'w', 'h'] as const).every((k) => Math.abs(a[k] - b[k]) <= SAME_BLOCK);
}

function keyOf(b: ArtifactCommentRegionBox): string {
  return `${b.page ?? ''}|${b.x}|${b.y}|${b.w}|${b.h}`;
}

/** A box's anchor entry, read off the element that marks it. */
export function boxOf(spot: Element): ArtifactCommentRegionBox | null {
  return markValue<ArtifactCommentRegionBox>(spot, 'box');
}

/**
 * The region picker and finder over `surfaces`. The elements marking boxes
 * are laid as anchors are found and boxes drawn, and the end of a pass of
 * finds lets go of the ones it did not name.
 */
export function regionSpots(surfaces: RegionSurfaces, base: SpotStrategy | null = null): SpotStrategy {
  const marks = laidMarks<ArtifactCommentRegionBox>({ field: 'box', keyOf, isPoint: (box) => box.w === 0 });

  /** The element marking `box` on `surface`; kept through this pass and `keepFor` more. */
  const lay = (surface: Surface, box: ArtifactCommentRegionBox, keepFor = 0): HTMLElement =>
    marks.lay(surface.el, box, {
      left: `${box.x * 100}%`,
      top: `${box.y * 100}%`,
      width: `${box.w * 100}%`,
      height: `${box.h * 100}%`,
    }, keepFor);

  /** A box in client coordinates on `surface`, as fractions of it; null for one too small to be meant. */
  const fractions = (surface: Surface, box: Edges): ArtifactCommentRegionBox | null => {
    const s = surface.el.getBoundingClientRect();
    if (!s.width || !s.height) return null;
    const left = Math.max(box.left, s.left);
    const top = Math.max(box.top, s.top);
    const right = Math.min(box.right, s.right);
    const bottom = Math.min(box.bottom, s.bottom);
    if (right - left < MIN_BOX_PX || bottom - top < MIN_BOX_PX) return null;
    // The size first, then a start that keeps it on the surface: a start rounded to its far edge would not.
    const w = side(Math.min(1, (right - left) / s.width));
    const h = side(Math.min(1, (bottom - top) / s.height));
    const x = Math.min(round3(clamp01((left - s.left) / s.width)), round3(1 - w));
    const y = Math.min(round3(clamp01((top - s.top) / s.height)), round3(1 - h));
    return { ...(surface.page ? { page: surface.page } : {}), x, y, w, h };
  };

  /** The surface's block at (x, y), as fractions of it. */
  const blockHere = (x: number, y: number) => {
    const block = surfaces.blockAt?.(x, y);
    const read = block && fractions(block.surface, block.edges);
    return block && read ? { block, read } : null;
  };

  /** `spot` marking `box`, holding the words the block it marks shows now, or none where it shows none. */
  const quoted = (spot: HTMLElement, box: ArtifactCommentRegionBox, quote: string): HTMLElement => {
    // Marked before the page's words were laid out, by a comment saved without them, or off a drawing of the
    // page that has since changed: the words are the page's as it is.
    const { quote: _had, ...rest } = box;
    marks.hold(spot, quote ? { ...rest, quote } : rest);
    return spot;
  };

  /**
   * The mark of the surface's block at (x, y), laid as a drawn box is, and
   * kept through the next pass as one is: the pointer outlines it before any
   * pass names it.
   */
  const blockUnder = (x: number, y: number): HTMLElement | null => {
    const here = blockHere(x, y);
    if (!here) return null;
    // The box it is already marked by, where it is: picked again, it is taken out, not added beside itself.
    const box = marks.find(here.block.surface.el, (had) => sameBlock(here.read, had)) ?? here.read;
    return quoted(lay(here.block.surface, box, 1), box, here.block.quote);
  };

  /** A mark under the pointer, which, where it marks the block there, holds that block's words. */
  const markAt = (spot: Element, x: number, y: number): Element => {
    const box = marks.valueOf(spot);
    const here = box && blockHere(x, y);
    if (here && sameBlock(here.read, box) && spot instanceof HTMLElement) quoted(spot, box, here.block.quote);
    return spot;
  };

  const picker: SpotPicker = {
    spotAt(target, x, y) {
      const mark = marks.spotAt(target);
      return mark ? markAt(mark, x, y) : blockUnder(x, y);
    },
    spotsIn: () => [],
    labelOf: () => null,
    anchorOf(spots) {
      // A new comment's picture is made as it is saved: a mark shared with a saved comment holds that one's.
      const boxes = spots.flatMap((s) => boxOf(s) ?? []).slice(0, MAX_REGION_BOXES).map(({ picture: _saved, ...box }) => box);
      // All on pages or none: a picture has no pages, and a PDF's every box is on one.
      return boxes.length ? { kind: 'region', boxes } : null;
    },
    rectsOf: marks.rectsOf,
    draw(box, from) {
      const surface = surfaces.at(from.x, from.y);
      const drawn = surface && fractions(surface, box);
      // Kept through the next pass, which may come before the layer names it as the draft.
      // Too thin to be a box: where a click drops a point, the drag does too, from where it began.
      const spot = surface && drawn ? lay(surface, drawn, 1) : picker.pointAt?.(from.x, from.y);
      return spot ? [spot] : [];
    },
    pointAt(x, y) {
      if (!surfaces.points) return null;
      const surface = surfaces.at(x, y);
      const s = surface?.el.getBoundingClientRect();
      if (!surface || !s?.width || !s.height) return null;
      const at = { x: round3(clamp01((x - s.left) / s.width)), y: round3(clamp01((y - s.top) / s.height)) };
      return lay(surface, { ...(surface.page ? { page: surface.page } : {}), ...at, w: 0, h: 0 }, 1);
    },
  };

  const findRegion = (anchor: RegionAnchor): Found | null => {
    const parts: (Element[] | null)[] = [];
    for (const box of anchor.boxes) {
      const on = surfaces.of(box.page);
      if (on && 'parked' in on) return { parked: on.parked };
      parts.push(on ? [lay(on, box)] : null);
    }
    return parts.some(Boolean) ? { parts } : null;
  };

  return {
    ...base,
    fresh() {
      base?.fresh?.();
      marks.fresh();
    },
    settled() {
      base?.settled?.();
      marks.settled();
    },
    dispose() {
      base?.dispose?.();
      marks.dispose();
    },
    spots: picker,
    find(anchor: ArtifactCommentAnchor) {
      return anchor.kind === 'region' ? findRegion(anchor) : (base?.find(anchor) ?? null);
    },
  };
}
