/**
 * The blocks of a PDF page a reader would point at: a paragraph, a heading, a
 * bullet, a table, a chart, an image. A PDF says where its glyphs go, not
 * what they make up, so the blocks are read off the page as it is drawn: ink
 * against the paper (`pageInk`), with the text layer's lines painted in
 * (`textLines`), joined across the gaps inside a block and kept apart by the
 * white space between blocks. A page with no text layer (a scan) is read the
 * same way.
 *
 * Nothing here touches the document or the app: a page's pixels and the boxes
 * of its text go in, blocks come out, all as fractions of the page.
 */
import {
  type Colour, type PageInk, type Px,
  areaOf, components, farFrom, fill, groundOf, heightOf, inkMask, isInk, joined, overlapAcross, overlapDown, shared, smear, widthOf,
} from './pageInk';
import { type Span, linesOf, median, onePerPlace, paintText, paintedSpans, proseCuts, spansIn, textArea, textSize, turned } from './textLines';

/** A box on a page, as fractions of it from its top-left. */
export interface PageBox {
  x: number;
  y: number;
  w: number;
  h: number;
}

/** A block, and whether a press inside it selects words (`text`) or it is drawn rather than written (`figure`). */
export interface PageBlock extends PageBox {
  kind: 'text' | 'figure';
}

/** An em is never over this share of the page's width: a slide's headline figures do not set the gaps words are joined across. */
const MAX_EM = 0.024;
/** How far a pixel is from the paper's colour before it is a tint: the shade behind every other row of a table, which is no ink of its own. */
const TINT = 10;
/** A page with under this share of it exactly one colour has no clean paper to read a tint against (a scan). */
const CLEAN_PAPER = 0.4;
/** A share of its box a block's text covers from which it is words, not a drawing. */
const TEXT_COVER = 0.3;
/** The most pieces a page is joined from. A dense page of text and tables comes to a few hundred. */
const MAX_PIECES = 1500;
/** The most times a page's columns are parted: each pass cuts every gutter it finds, so a page needs a few. */
const MAX_RIVER_PASSES = 24;
/**
 * A component this much of the page, whose ink fills this little of its box
 * and lies this little inside it, is a frame around content, not content. A
 * table of dotted leaders is as thin, but all through.
 */
const FRAME_AREA = 0.35;
const FRAME_FILL = 0.25;
const FRAME_CORE = 0.4;
/** A solid component this much of the page, this full, with this much of it under text, is a panel its text is set on. */
const PANEL_AREA = 0.04;
const PANEL_FILL = 0.6;
const PANEL_TEXT = 0.15;
/** How wide, in ems, a box may be and still be the narrow one beside another, or the few words against a drawing. */
const NARROW = 9;
/** How far apart, in ems, two boxes side by side are still one. */
const REACH = 6;

/** What a harness tuning the detector outside the app draws over a page, to show why it was read as it was. */
export interface BlockTrace {
  lineHeight: number;
  across: number;
  down: number;
  paper: Colour;
  /** The joined ink the pieces are read off, after the columns are parted. */
  joined?: Uint8Array;
}

/** A page being read: its ink as the steps so far leave it, its text, and an em, the unit every gap is measured in. */
interface Page {
  W: number;
  H: number;
  ink: PageInk;
  mask: Uint8Array;
  spans: readonly Span[];
  em: number;
}

/** An em, in pixels: the text layer's own size, else the height of the page's commonest small marks, which are its letters. */
function emOf(spans: readonly Span[], drawn: readonly Px[], W: number, H: number): number {
  const size = textSize(spans) ?? (median(drawn.map(heightOf).filter((h) => h >= 2 && h <= H / 12)) ?? 5) * 1.4;
  return Math.max(Math.min(size, W * MAX_EM), 4);
}

/** The share of `c` under the text whose middle is in it. */
const written = (page: Page, c: Px) => textArea(spansIn(c, page.spans)) / areaOf(c);

/** Large enough to hold paragraphs of its own. */
const panelSized = ({ W, H, em }: Page, c: Px) => areaOf(c) >= PANEL_AREA * W * H && Math.min(widthOf(c), heightOf(c)) >= em * 6;

/**
 * A tinted panel with text set on it (a boxed aside, a shaded page) is paper
 * to what it holds: inside it, ink is what differs from the panel's own
 * colour. `labels` is each pixel's component of `drawn`, counted from 1.
 */
function rebasePanels(page: Page, drawn: readonly Px[], labels: Int32Array): void {
  const { W, ink, mask } = page;
  drawn.forEach((c, at) => {
    if (!panelSized(page, c) || c.n < PANEL_FILL * areaOf(c) || written(page, c) < PANEL_TEXT) return;
    const own = (i: number) => labels[i] === at + 1;
    const ground = groundOf(ink, own);
    if (ground.share < 0.5) return;
    for (let y = c.y0; y <= c.y1; y++) {
      for (let i = y * W + c.x0; i <= y * W + c.x1; i++) if (own(i)) mask[i] = isInk(ink.data, i, ground.colour) ? 1 : 0;
    }
  });
}

/**
 * A band of tint, too pale to be ink, is the shade behind a table's row or a
 * note: what stands on it is one block. One large enough to hold paragraphs
 * is left as the paper it is to them.
 */
function fillTintBands(page: Page, paper: Colour): void {
  const { W, H, ink, mask, em } = page;
  const tint = new Uint8Array(W * H);
  for (let i = 0; i < tint.length; i++) if (!mask[i] && farFrom(ink.data, i, paper) > TINT) tint[i] = 1;
  for (const c of components(tint, W, H)) {
    if (widthOf(c) < em * 8 || heightOf(c) < em * 0.5 || c.n < 0.6 * areaOf(c) || panelSized(page, c)) continue;
    fill(mask, W, H, c.x0, c.y0, c.x1 + 1, c.y1 + 1);
  }
}

interface River {
  top: number;
  bottom: number;
  left: number;
  right: number;
  /** What is left and right of it in `c`, over its rows. */
  sides: [Px, Px];
}

/**
 * A tall blank running down inside `c`, ink on both sides of it: the gutter
 * between two columns that something across their top or foot (a heading, a
 * band, a rule) made one component. The tallest, or null where it has none.
 */
function riverIn(mask: Uint8Array, W: number, c: Px, least: { width: number; height: number }): River | null {
  const w = widthOf(c);
  const run = new Int32Array(w);
  let best: { top: number; bottom: number; left: number; right: number } | null = null;
  for (let y = c.y0; y <= c.y1; y++) {
    for (let x = 0; x < w; x++) run[x] = mask[y * W + c.x0 + x] ? 0 : run[x]! + 1;
    // Not along the box's own edges: a blank there is beside the block, not inside it.
    for (let x = 1; x < w - 1;) {
      if (run[x]! < least.height) {
        x += 1;
        continue;
      }
      let end = x;
      let low = run[x]!;
      while (end + 1 < w - 1 && run[end + 1]! >= least.height) {
        end += 1;
        low = Math.min(low, run[end]!);
      }
      if (end - x + 1 >= least.width && (!best || low > best.bottom - best.top + 1)) best = { top: y - low + 1, bottom: y, left: c.x0 + x, right: c.x0 + end };
      x = end + 1;
    }
  }
  if (!best) return null;
  const { top, bottom } = best;
  // A column on each side: ink on most of its rows. The blank beside a paragraph's short lines has the ends of its long ones only.
  const side = (x0: number, x1: number): Px | null => {
    let rows = 0;
    for (let y = top; y <= bottom; y++) {
      for (let x = x0; x <= x1; x++) {
        if (!mask[y * W + x]) continue;
        rows += 1;
        break;
      }
    }
    return rows >= 0.5 * (bottom - top + 1) ? { x0, x1, y0: top, y1: bottom, n: 0 } : null;
  };
  const left = side(c.x0, best.left - 1);
  const right = side(best.right + 1, c.x1);
  return left && right ? { top, bottom, left: best.left, right: best.right, sides: [left, right] } : null;
}

/**
 * Parts what ends a gutter of `c` from the columns beside the gutter, at
 * `row`, the first past it going `step`. What ends it is a heading or a band
 * across both columns, parted from them along its edge, unless the gutter
 * carries on past it within a line or two: then it is one line of a column
 * run over into the gutter, and is cut where it crosses.
 */
function cutAtRiverEnd(smeared: Uint8Array, W: number, c: Px, river: River, row: number, step: 1 | -1, em: number): void {
  const blank = (y: number) => {
    for (let x = river.left; x <= river.right; x++) if (smeared[y * W + x]) return false;
    return true;
  };
  let past = row;
  while (past >= c.y0 && past <= c.y1 && !blank(past)) past += step;
  let beyond = past;
  while (beyond >= c.y0 && beyond <= c.y1 && blank(beyond)) beyond += step;
  if (Math.abs(past - row) <= em * 1.5 && Math.abs(beyond - past) >= em * 2) {
    for (let y = row; y !== past; y += step) for (let x = river.left; x <= river.right; x++) smeared[y * W + x] = 0;
  } else {
    for (let x = c.x0; x <= c.x1; x++) smeared[row * W + x] = 0;
  }
}

/**
 * Columns joined by what runs across their top or foot are parted there in
 * `smeared`, a row at a time, until none are. `across` is the widest gap the
 * ink was joined over, which a gutter is wider than.
 */
function partColumns(page: Page, smeared: Uint8Array, across: number): void {
  const { W, H, em } = page;
  for (let pass = 0; pass < MAX_RIVER_PASSES; pass++) {
    let cut = false;
    for (const c of components(smeared, W, H)) {
      const river = heightOf(c) > em * 5 && riverIn(smeared, W, c, { width: across + 1, height: Math.round(Math.max(em * 5, heightOf(c) * 0.35)) });
      // A column of words on one side of it at least: the blank inside a chart has none.
      if (!river || !river.sides.some((side) => written(page, side) >= 0.4)) continue;
      for (const [row, step] of [[river.top - 1, -1], [river.bottom + 1, 1]] as const) {
        if (row < c.y0 || row > c.y1) continue;
        cutAtRiverEnd(smeared, W, c, river, row, step, em);
        cut = true;
      }
    }
    if (!cut) return;
  }
}

/** `pieces` less a frame drawn around the page's content, which is not content. `ids` is each pixel's piece, counted from 1. */
function withoutFrames(pieces: readonly Px[], ids: Int32Array, W: number, H: number): Px[] {
  return pieces.filter((c, at) => {
    if (areaOf(c) <= FRAME_AREA * W * H || c.n >= FRAME_FILL * areaOf(c)) return true;
    const dx = Math.round(widthOf(c) * 0.1);
    const dy = Math.round(heightOf(c) * 0.1);
    let core = 0;
    for (let y = c.y0 + dy; y <= c.y1 - dy; y++) for (let x = c.x0 + dx; x <= c.x1 - dx; x++) if (ids[y * W + x] === at + 1) core += 1;
    return core >= FRAME_CORE * c.n;
  });
}

/**
 * `boxes` with every pair `same` says is one block joined, until none is. A
 * box that grew is tried against the rest again before the next one is, so a
 * page of thousands of marks (a scatter chart, a scan's speckle) costs a few
 * passes over the pairs and not one pass for each join.
 */
function merged(boxes: readonly Px[], same: (a: Px, b: Px) => boolean): Px[] {
  const out = boxes.slice();
  for (let changed = true; changed;) {
    changed = false;
    for (let a = 0; a < out.length; a++) {
      for (let b = a + 1; b < out.length; b++) {
        if (!same(out[a]!, out[b]!)) continue;
        out[a] = joined(out[a]!, out[b]!);
        out.splice(b, 1);
        b = a;
        changed = true;
      }
    }
  }
  return out;
}

/** The gap between two boxes side by side, in pixels; negative where they overlap across. */
const gapAcross = (a: Px, b: Px) => -overlapAcross(a, b);

/** How much of the shorter one's height two boxes share, as a share of it. */
function rowsShared(a: Px, b: Px): number {
  const h = overlapDown(a, b);
  return h <= 0 ? 0 : h / Math.min(heightOf(a), heightOf(b));
}

/** A box mostly inside another is part of it: a legend in its chart, a cell in its table. */
const inside = (a: Px, b: Px) => shared(a, b) >= 0.5 * Math.min(areaOf(a), areaOf(b));

/** Not text set up the page (a margin stamp), which stands beside every line it passes. */
function upright(page: Page, c: Px): boolean {
  const held = spansIn(c, page.spans);
  return !held.length || textArea(held.filter(turned)) < 0.5 * textArea(held);
}

/** Whether `slim` heads or ends a column of wider blocks of its own, clear of `other`: a short heading in the next column of text. */
function stacked({ em }: Page, all: readonly Px[], slim: Px, other: Px): boolean {
  return all.some((c) => {
    if (c === slim || c === other || widthOf(c) < Math.max(em * NARROW, widthOf(slim) * 2)) return false;
    if (Math.abs(c.x0 - slim.x0) > em || gapAcross(c, other) < 0) return false;
    const gap = Math.max(c.y0 - slim.y1, slim.y0 - c.y1) - 1;
    return gap >= 0 && gap <= em * 2.5;
  });
}

/**
 * A narrow box beside another on the same rows is a column of its table, a
 * bullet of its item, a number of its heading. Not one `stacked` in a column
 * of its own among `all`, the page's boxes, and not text set up the page.
 */
function beside(page: Page, all: readonly Px[], a: Px, b: Px): boolean {
  const gap = gapAcross(a, b);
  if (gap < 0 || gap > page.em * REACH || rowsShared(a, b) < 0.6) return false;
  const [slim, other] = widthOf(a) <= widthOf(b) ? [a, b] : [b, a];
  return widthOf(slim) <= page.em * NARROW && upright(page, slim) && upright(page, other) && !stacked(page, all, slim, other);
}

/** The share of `c` its text covers, each span kept to the box. */
function covered(page: Page, c: Px): number {
  return spansIn(c, page.spans).reduce((sum, s) => sum + Math.max(0, Math.min(s.x1, c.x1 + 1) - Math.max(s.x0, c.x0)) * Math.max(0, Math.min(s.y1, c.y1 + 1) - Math.max(s.y0, c.y0)), 0) / areaOf(c);
}

const kindOf = (page: Page, c: Px): PageBlock['kind'] => (covered(page, c) > TEXT_COVER ? 'text' : 'figure');

/** A few words right against a drawing, within its width or its height, are its own: an axis's labels, a legend. */
function captions(page: Page, a: Px, b: Px): boolean {
  const { em } = page;
  const [small, big] = areaOf(a) <= areaOf(b) ? [a, b] : [b, a];
  if (Math.max(widthOf(small), heightOf(small)) > em * NARROW || Math.min(widthOf(big), heightOf(big)) < em * 4) return false;
  const across = overlapAcross(small, big);
  const down = overlapDown(small, big);
  const near = em * 1.2;
  if (!((across >= 0.8 * widthOf(small) && -down <= near) || (down >= 0.8 * heightOf(small) && -across <= near))) return false;
  // Asked last: each reads every span of the page.
  return spansIn(small, page.spans).length > 0 && kindOf(page, big) === 'figure';
}

/** The pieces joined into the boxes a reader would point at, pass after pass until one joins none. */
function joinPieces(page: Page, pieces: readonly Px[]): Px[] {
  let boxes = merged(pieces, inside);
  for (let again = true; again;) {
    // `stacked` reads the boxes as the pass began, not as its joins leave them.
    const began = boxes;
    boxes = merged(merged(merged(began, (a, b) => beside(page, began, a, b)), (a, b) => captions(page, a, b)), inside);
    again = boxes.length < began.length;
  }
  return boxes;
}

/** A speck or a hairline is no block. */
const isSpeck = (c: Px) => widthOf(c) <= 5 || heightOf(c) <= 2;

/**
 * The box of the ink inside rows `from` up to `to` of `c`, a row on a cut
 * going to the band under it; null where there is none. Read off the ink as
 * painted, not as joined, so a paragraph's box hugs its words.
 */
function inkBox({ W, H, mask }: Page, c: Px, from: number, to: number): Px | null {
  const out: Px = { x0: W, y0: H, x1: -1, y1: -1, n: 0 };
  for (let y = Math.max(c.y0, Math.ceil(from)); y <= c.y1 && y < to; y++) {
    for (let x = c.x0; x <= c.x1; x++) {
      if (!mask[y * W + x]) continue;
      out.n += 1;
      if (x < out.x0) out.x0 = x;
      if (x > out.x1) out.x1 = x;
      if (y < out.y0) out.y0 = y;
      if (y > out.y1) out.y1 = y;
    }
  }
  return out.n ? out : null;
}

/** `boxes` as the page's blocks, in reading order, a run of prose cut into its headings and paragraphs. */
function blocksOf(page: Page, boxes: readonly Px[]): PageBlock[] {
  const { W, H } = page;
  const blocks: PageBlock[] = [];
  for (const c of boxes) {
    if (isSpeck(c)) continue;
    const kind = kindOf(page, c);
    const lines = kind === 'text' ? linesOf(spansIn(c, page.spans)) : [];
    // Prose runs its lines unbroken; a table's rows, and two columns side by side, are parted by wide blanks, and stay whole.
    const prose = lines.length >= 2 && median(lines.map((l) => l.gap / Math.max(1, l.size)))! < 1.2;
    const cuts = prose ? proseCuts(lines) : [];
    const edges = [c.y0 - 0.5, ...cuts, c.y1 + 0.5];
    for (let i = 1; i < edges.length; i++) {
      const part = cuts.length ? inkBox(page, c, edges[i - 1]!, edges[i]!) : c;
      if (!part || isSpeck(part)) continue;
      blocks.push({ x: part.x0 / W, y: part.y0 / H, w: widthOf(part) / W, h: heightOf(part) / H, kind });
    }
  }
  return blocks.sort((a, b) => a.y - b.y || a.x - b.x);
}

/**
 * The page's blocks, in reading order. `text` is the boxes of the page's text
 * layer, where it has one: it sets the size of a line, which the gaps are
 * measured in, says which blocks are words, and cuts a run of prose into its
 * paragraphs. `trace` is a tuning harness's; the app passes none.
 */
export function detectBlocks(ink: PageInk, text: readonly PageBox[], trace?: (t: BlockTrace) => void): PageBlock[] {
  const { width: W, height: H } = ink;
  if (W < 16 || H < 16) return [];
  const { colour: paper, flat } = groundOf(ink);
  const mask = inkMask(ink, paper);
  const spans = onePerPlace(text.filter((t) => t.w > 0 && t.h > 0)
    .map((t) => ({ x0: t.x * W, y0: t.y * H, x1: (t.x + t.w) * W, y1: (t.y + t.h) * H })));
  const painted = paintedSpans(mask, W, H, spans);
  const labels = new Int32Array(W * H);
  const drawn = components(mask, W, H, labels);
  const page: Page = { W, H, ink, mask, spans, em: emOf(spans, drawn, W, H) };

  rebasePanels(page, drawn, labels);
  if (flat >= CLEAN_PAPER) fillTintBands(page, paper);
  paintText(mask, W, H, painted);

  // What the pixels alone join, for a drawing's parts and a page with no text layer. Across, a gap narrower
  // than the gutter between two columns of text, which is seldom under an em and a quarter. Down, the blank
  // between two lines of a paragraph set at the usual spacing.
  const across = Math.max(3, Math.round(page.em * 0.9));
  const down = Math.max(2, Math.round(page.em * 0.7));
  const smeared = smear(smear(mask, W, H, true, across), W, H, false, down);
  partColumns(page, smeared, across);
  trace?.({ lineHeight: page.em, across, down, paper, joined: smeared });
  const ids = new Int32Array(W * H);
  const pieces = withoutFrames(components(smeared, W, H, ids), ids, W, H);
  // A page still in thousands of pieces is grain on a scan or a field of marks, not blocks to pick, and joining
  // them is work for every pair: it has none, and a box is still drawn on it.
  if (pieces.length > MAX_PIECES) return [];
  return blocksOf(page, joinPieces(page, pieces));
}

/** The block at a point on the page, as fractions of it: the smallest that holds it, so a block inside another is reached. */
export function blockAt(blocks: readonly PageBlock[], x: number, y: number): PageBlock | null {
  let best: PageBlock | null = null;
  for (const b of blocks) {
    if (x < b.x || x > b.x + b.w || y < b.y || y > b.y + b.h) continue;
    if (!best || b.w * b.h < best.w * best.h) best = b;
  }
  return best;
}
