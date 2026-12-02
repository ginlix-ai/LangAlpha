import { afterEach, describe, expect, it } from 'vitest';
import type { RegionAnchor } from '@/types/artifacts';
import { OWN_ATTR, ownChange } from '../../spotKit';
import { boxOf, regionSpots, type RegionSurfaces } from '../regionSpots';

/** A surface 400 by 200 at (100, 50), as the browser would lay it out. */
function surface(): HTMLElement {
  const el = document.createElement('div');
  el.getBoundingClientRect = () => new DOMRect(100, 50, 400, 200);
  document.body.appendChild(el);
  return el;
}

function surfaces(el: HTMLElement, page?: number): RegionSurfaces {
  return {
    points: page === undefined,
    at: (x, y) => (x >= 100 && x <= 500 && y >= 50 && y <= 250 ? { el, ...(page ? { page } : {}) } : null),
    of: (p) => (p === page ? { el, ...(page ? { page } : {}) } : null),
  };
}

afterEach(() => {
  document.body.innerHTML = '';
});

describe('regionSpots', () => {
  it('draws a box as fractions of its surface, clipped to it, and saves it', () => {
    const el = surface();
    const { spots } = regionSpots(surfaces(el, 3));
    const [drawn] = spots!.draw!({ left: 140, top: 70, right: 900, bottom: 150 }, { x: 140, y: 70 });
    expect(boxOf(drawn!)).toEqual({ page: 3, x: 0.1, y: 0.1, w: 0.9, h: 0.4 });
    expect(spots!.anchorOf([drawn!])).toEqual({ kind: 'region', boxes: [{ page: 3, x: 0.1, y: 0.1, w: 0.9, h: 0.4 }] });
    expect(el.querySelector(`[${OWN_ATTR}] .comment-region`)).toBe(drawn);
  });

  it('makes a slip a point where a click drops one, and draws nothing off every surface', () => {
    const image = regionSpots(surfaces(surface()));
    expect(boxOf(image.spots!.draw!({ left: 140, top: 70, right: 143, bottom: 150 }, { x: 140, y: 70 })[0]!)).toEqual({ x: 0.1, y: 0.1, w: 0, h: 0 });
    expect(image.spots!.draw!({ left: 10, top: 10, right: 200, bottom: 200 }, { x: 10, y: 10 })).toEqual([]);
    const pdf = regionSpots(surfaces(surface(), 1));
    expect(pdf.spots!.draw!({ left: 140, top: 70, right: 143, bottom: 150 }, { x: 140, y: 70 })).toEqual([]);
  });

  it('drops a point where an image takes them, and not on a PDF page', () => {
    const image = regionSpots(surfaces(surface()));
    expect(boxOf(image.spots!.pointAt!(300, 100)!)).toEqual({ x: 0.5, y: 0.25, w: 0, h: 0 });
    const pdf = regionSpots(surfaces(surface(), 1));
    expect(pdf.spots!.pointAt!(300, 100)).toBeNull();
  });

  it('finds a stored box on the element it was drawn as, and lets go of boxes no comment names', () => {
    const el = surface();
    const strategy = regionSpots(surfaces(el));
    const [drawn] = strategy.spots!.draw!({ left: 140, top: 70, right: 300, bottom: 150 }, { x: 140, y: 70 });
    const anchor = strategy.spots!.anchorOf([drawn!]) as RegionAnchor;
    const pass = (...anchors: RegionAnchor[]) => {
      strategy.fresh!();
      const found = anchors.map((a) => strategy.find(a));
      strategy.settled!();
      return found;
    };
    expect(pass(anchor)).toEqual([{ parts: [[drawn]] }]);
    // A box just drawn waits a pass for the layer to name it as the draft.
    const [stray] = strategy.spots!.draw!({ left: 400, top: 200, right: 480, bottom: 240 }, { x: 400, y: 200 });
    pass(anchor);
    expect(stray!.isConnected).toBe(true);
    // Named by the draft, then let go: gone at the end of the first pass without it.
    const strayAnchor = strategy.spots!.anchorOf([stray!]) as RegionAnchor;
    pass(anchor, strayAnchor);
    expect(stray!.isConnected).toBe(true);
    pass(anchor);
    expect(stray!.isConnected).toBe(false);
    expect(drawn!.isConnected).toBe(true);
  });

  it('keeps a thin box a box on a very large surface', () => {
    const el = document.createElement('div');
    el.getBoundingClientRect = () => new DOMRect(0, 0, 20000, 1000);
    document.body.appendChild(el);
    const { spots } = regionSpots({ points: false, at: () => ({ el, page: 1 }), of: () => ({ el, page: 1 }) });
    const [drawn] = spots!.draw!({ left: 100, top: 100, right: 106, bottom: 120 }, { x: 100, y: 100 });
    expect(boxOf(drawn!)).toEqual({ page: 1, x: 0.005, y: 0.1, w: 0.001, h: 0.02 });
    // Flush with the far edge, its start rounded there: kept on the surface.
    const [edge] = spots!.draw!({ left: 19994, top: 980, right: 20000, bottom: 1000 }, { x: 19994, y: 980 });
    expect(boxOf(edge!)).toEqual({ page: 1, x: 0.999, y: 0.98, w: 0.001, h: 0.02 });
  });

  it('leaves other anchors to the strategy it is laid over', () => {
    const strategy = regionSpots(surfaces(surface()), { find: () => ({ parked: document.body }) });
    expect(strategy.find({ kind: 'text', quote: 'net revenue', page: 2 })).toEqual({ parked: document.body });
  });

  it('tells its own boxes from a change to the file', () => {
    const el = surface();
    const strategy = regionSpots(surfaces(el));
    const records: MutationRecord[] = [];
    const watch = new MutationObserver((r) => records.push(...r));
    watch.observe(el, { childList: true, subtree: true });
    strategy.spots!.draw!({ left: 140, top: 70, right: 300, bottom: 150 }, { x: 140, y: 70 });
    el.appendChild(document.createElement('p'));
    const seen = [...records, ...watch.takeRecords()];
    watch.disconnect();
    // The layer laid on the surface, then the box in it; then a paragraph of the file.
    expect(seen.map(ownChange)).toEqual([true, true, false]);
  });

  it('picks the block of the surface at a point as a box with its words, the same element each time', () => {
    const el = surface();
    const read = { ...surfaces(el, 2), blockAt: (x: number, y: number) => (x < 300
      ? { surface: { el, page: 2 }, edges: { left: 140, top: 70, right: 300, bottom: 110 }, quote: 'Revenue rose 12%.' }
      : y < 150 ? { surface: { el, page: 2 }, edges: { left: 320, top: 70, right: 480, bottom: 150 }, quote: '' } : null) };
    const { spots } = regionSpots(read);
    const block = spots!.spotAt(el, 200, 90)!;
    expect(boxOf(block)).toEqual({ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2, quote: 'Revenue rose 12%.' });
    expect(spots!.spotAt(el, 260, 100)).toBe(block);
    const chart = spots!.spotAt(el, 400, 100)!;
    expect(boxOf(chart)).toEqual({ page: 2, x: 0.55, y: 0.1, w: 0.4, h: 0.4 });
    expect(spots!.spotAt(el, 400, 200)).toBeNull();
    expect(spots!.anchorOf([block, chart])).toEqual({
      kind: 'region',
      boxes: [{ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2, quote: 'Revenue rose 12%.' }, { page: 2, x: 0.55, y: 0.1, w: 0.4, h: 0.4 }],
    });
    // A surface that reads no blocks picks none: a click there is a point, or nothing.
    const bare = surface();
    expect(regionSpots(surfaces(bare, 1)).spots!.spotAt(bare, 200, 90)).toBeNull();
  });

  it('takes a block read a pixel off after a redraw for the one it already marked', () => {
    const el = surface();
    let edges = { left: 140, top: 70, right: 300, bottom: 110 };
    const { spots } = regionSpots({ ...surfaces(el, 2), blockAt: () => ({ surface: { el, page: 2 }, edges, quote: 'Revenue rose 12%.' }) });
    const block = spots!.spotAt(el, 200, 90)!;
    edges = { left: 140.6, top: 70, right: 300.4, bottom: 110.3 };
    expect(spots!.spotAt(el, 200, 90)).toBe(block);
    // Somewhere else on the page, it is another block.
    edges = { left: 150, top: 70, right: 310, bottom: 110 };
    expect(spots!.spotAt(el, 200, 90)).not.toBe(block);
  });

  it('gives a block its words once the page has them, and a new comment no picture of an older one', () => {
    const el = surface();
    let quote = '';
    const strategy = regionSpots({ ...surfaces(el, 2), blockAt: () => ({ surface: { el, page: 2 }, edges: { left: 140, top: 70, right: 300, bottom: 110 }, quote }) });
    // Hovered while the page's words were still being laid out.
    const early = strategy.spots!.spotAt(el, 200, 90)!;
    expect(boxOf(early)).toEqual({ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2 });
    quote = 'Revenue rose 12%.';
    expect(strategy.spots!.spotAt(el, 200, 90)).toBe(early);
    expect(boxOf(early)?.quote).toBe('Revenue rose 12%.');

    // A saved comment on the same block shares the mark, and its box names its picture.
    document.body.innerHTML = '';
    const again = surface();
    const saved = regionSpots({ ...surfaces(again, 2), blockAt: () => ({ surface: { el: again, page: 2 }, edges: { left: 140, top: 70, right: 300, bottom: 110 }, quote }) });
    saved.find({ kind: 'region', boxes: [{ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2, quote, picture: 'box-1.png' }] });
    const shared = saved.spots!.spotAt(again, 200, 90)!;
    expect(boxOf(shared)?.picture).toBe('box-1.png');
    expect(saved.spots!.anchorOf([shared])).toEqual({ kind: 'region', boxes: [{ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2, quote }] });
  });

  it('gives a block its words when a pick lands on its mark, and none to a drawn box', () => {
    const el = surface();
    const strategy = regionSpots({ ...surfaces(el, 2), blockAt: () => ({ surface: { el, page: 2 }, edges: { left: 140, top: 70, right: 300, bottom: 110 }, quote: 'Revenue rose 12%.' }) });
    // A comment saved on the block without its words, and a box drawn inside it.
    strategy.find({ kind: 'region', boxes: [{ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2 }] });
    strategy.find({ kind: 'region', boxes: [{ page: 2, x: 0.2, y: 0.15, w: 0.1, h: 0.05 }] });
    const [saved, drawn] = [...el.querySelectorAll('.comment-region')];
    // With the add key held the marks take the pointer, so the target is the mark itself.
    expect(strategy.spots!.spotAt(saved!, 200, 90)).toBe(saved);
    expect(boxOf(saved!)?.quote).toBe('Revenue rose 12%.');
    expect(strategy.spots!.spotAt(drawn!, 200, 90)).toBe(drawn);
    expect(boxOf(drawn!)?.quote).toBeUndefined();
  });

  it('lets a mark go of words the block there no longer shows', () => {
    const el = surface();
    let quote = 'Revenue rose 12%.';
    const strategy = regionSpots({ ...surfaces(el, 2), blockAt: () => ({ surface: { el, page: 2 }, edges: { left: 140, top: 70, right: 300, bottom: 110 }, quote }) });
    const block = strategy.spots!.spotAt(el, 200, 90)!;
    expect(boxOf(block)?.quote).toBe('Revenue rose 12%.');
    // The page drawn again from another document, a figure where the words were.
    quote = '';
    expect(strategy.spots!.spotAt(el, 200, 90)).toBe(block);
    expect(boxOf(block)?.quote).toBeUndefined();
    expect(strategy.spots!.anchorOf([block])).toEqual({ kind: 'region', boxes: [{ page: 2, x: 0.1, y: 0.1, w: 0.4, h: 0.2 }] });
  });
});
