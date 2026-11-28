/**
 * What a PDF page's text layer says of its lines: where each run of words
 * sits, how far apart the page sets its lines, and where a run of prose
 * turns from one paragraph to the next. The text layer knows where the words
 * are, at any size, better than their pixels show.
 */
import { type Px, fill } from './pageInk';

/** A box of the text layer, in the ink's pixels and parts of one: its far edges are where it ends, not its last pixel. */
export interface Span {
  x0: number;
  y0: number;
  x1: number;
  y1: number;
}

export const tall = (s: Span) => s.y1 - s.y0;
export const wide = (s: Span) => s.x1 - s.x0;
/** Set up the page, not along it: a margin stamp. */
export const turned = (s: Span) => tall(s) > 2 * wide(s);

/** The paper `spans` cover, in pixels, counting twice what two of them share. */
export function textArea(spans: readonly Span[]): number {
  return spans.reduce((sum, s) => sum + tall(s) * wide(s), 0);
}

export function median(values: number[]): number | null {
  if (!values.length) return null;
  const sorted = values.slice().sort((a, b) => a - b);
  return sorted[sorted.length >> 1]!;
}

function tally(counts: Map<number, number>, key: number, by = 1): void {
  counts.set(key, (counts.get(key) ?? 0) + by);
}

/** The key counted most, the first counted of those that tie, and its count: `[0, 0]` where nothing is. */
function commonest(counts: Map<number, number>): [key: number, count: number] {
  let best: [number, number] = [0, 0];
  for (const entry of counts) if (entry[1] > best[1]) best = entry;
  return best;
}

/**
 * A span drawn in to the ink under it, across, for painting. The text layer
 * sets a span's width by measuring its words in a font of the browser's,
 * which under some languages is not the one its box is then drawn in: the
 * box runs past the words into the gutter, and would join one column to the
 * next. A span over no ink at all (words hidden over a scan's picture) is
 * left as it is. Lines are still read from the spans as given: a line that
 * opens with a wide bracket starts at its paragraph's edge, not at the
 * bracket's ink.
 */
function inked(mask: Uint8Array, W: number, H: number, s: Span): Span {
  const top = Math.max(0, Math.floor(s.y0));
  const bottom = Math.min(H - 1, Math.ceil(s.y1) - 1);
  const blank = (x: number) => {
    for (let y = top; y <= bottom; y++) if (mask[y * W + x]) return false;
    return true;
  };
  let left = Math.max(0, Math.floor(s.x0));
  let right = Math.min(W - 1, Math.ceil(s.x1) - 1);
  while (right > left && blank(right)) right -= 1;
  while (left < right && blank(left)) left += 1;
  if (left === right && blank(left)) return s;
  return { ...s, x0: Math.max(s.x0, left), x1: Math.min(s.x1, right + 1) };
}

/**
 * `spans` with each set twice in one place left once, to a pixel on every
 * edge: bold faked by printing the same words again a hair to one side, or a
 * second layer of them, which the text layer lays as two spans. Counted twice
 * they would cover a drawing's labels twice over and read it as words.
 */
export function onePerPlace(spans: readonly Span[]): Span[] {
  // By the pixel each starts at: a copy starts within one of its own, so only the cells around it are looked in.
  const cells = new Map<string, Span[]>();
  const kept: Span[] = [];
  for (const s of spans) {
    const cx = Math.round(s.x0);
    const cy = Math.round(s.y0);
    let again = false;
    for (let dx = -1; dx <= 1 && !again; dx++) {
      for (let dy = -1; dy <= 1 && !again; dy++) {
        again = !!cells.get(`${cx + dx}|${cy + dy}`)?.some((t) => Math.abs(t.x0 - s.x0) <= 1 && Math.abs(t.y0 - s.y0) <= 1
          && Math.abs(t.x1 - s.x1) <= 1 && Math.abs(t.y1 - s.y1) <= 1);
      }
    }
    if (again) continue;
    const key = `${cx}|${cy}`;
    cells.set(key, [...(cells.get(key) ?? []), s]);
    kept.push(s);
  }
  return kept;
}

/**
 * `spans` as they are painted into the ink (`inked`), read off `mask` before
 * anything is painted in: only what the page itself drew says where a line's
 * words end. A span set twice in one place (bold faked by overprinting, a
 * second layer of the same words) is painted once.
 */
export function paintedSpans(mask: Uint8Array, W: number, H: number, spans: readonly Span[]): Span[] {
  const places = new Map<string, Span>();
  for (const s of spans) {
    const p = inked(mask, W, H, s);
    places.set(`${Math.round(p.x0)}|${Math.round(p.y0)}|${Math.round(p.x1)}|${Math.round(p.y1)}`, p);
  }
  return [...places.values()];
}

/** The size of the page's smaller common text, in pixels; null where it has too little to say. */
export function textSize(spans: readonly Span[]): number | null {
  if (spans.length < 3) return null;
  const heights = spans.map(tall).sort((a, b) => a - b);
  return heights[Math.floor(heights.length * 0.3)]!;
}

/**
 * Whether two spans are set in one size, near enough: a line of a paragraph
 * and the next, one of them perhaps set a little smaller to fit its measure.
 */
function sameSize(a: Span, b: Span): boolean {
  return Math.max(tall(a), tall(b)) <= 1.25 * Math.min(tall(a), tall(b));
}

/** Whether `b` sits under (or over) at least half of the narrower of the two. */
function inColumn(a: Span, b: Span): boolean {
  return Math.min(a.x1, b.x1) - Math.max(a.x0, b.x0) >= 0.5 * Math.min(wide(a), wide(b));
}

const sizeKey = (s: Span) => Math.round(tall(s) * 2);

/**
 * How far apart the page sets the lines of a paragraph, top to top, for each
 * size of text it has enough of to say: the commonest step from a line to
 * the one under it in the same size. A page's body, its footnotes and its
 * captions each keep their own.
 */
function linePitches(byTop: readonly Span[]): Map<number, number> {
  const steps = new Map<number, Map<number, number>>();
  for (let i = 0; i < byTop.length; i++) {
    const a = byTop[i]!;
    for (let j = i + 1; j < byTop.length; j++) {
      const b = byTop[j]!;
      const step = b.y0 - a.y0;
      if (step > tall(a) * 3) break;
      if (step < tall(a) * 0.6 || !sameSize(a, b) || !inColumn(a, b)) continue;
      const bins = steps.get(sizeKey(a)) ?? new Map<number, number>();
      steps.set(sizeKey(a), bins);
      tally(bins, Math.round(step * 2));
      break;
    }
  }
  const pitches = new Map<number, number>();
  for (const [size, bins] of steps) {
    const [bin, seen] = commonest(bins);
    if (seen >= 3) pitches.set(size, bin / 2);
  }
  return pitches;
}

/** The spans whose middle is in `box`. */
export function spansIn(box: Px, spans: readonly Span[]): Span[] {
  return spans.filter((s) => {
    const cx = (s.x0 + s.x1) / 2;
    const cy = (s.y0 + s.y1) / 2;
    // A box's far pixels are its own, and the edge past them is its neighbour's.
    return cx >= box.x0 && cx < box.x1 + 1 && cy >= box.y0 && cy < box.y1 + 1;
  });
}

/** A line of a block's text: its box, the size most of it is set in, and the widest blank inside it. */
export interface Line {
  top: number;
  bottom: number;
  left: number;
  right: number;
  size: number;
  /** The widest blank between two of its spans, in pixels. */
  gap: number;
}

/** `spans` as the lines they make, top to bottom: spans that share most of a row are one line. */
export function linesOf(spans: readonly Span[]): Line[] {
  const rows: Span[][] = [];
  let band: { top: number; bottom: number } | null = null;
  for (const s of spans.slice().sort((a, b) => a.y0 + a.y1 - (b.y0 + b.y1))) {
    const middle = (s.y0 + s.y1) / 2;
    if (band && middle < band.bottom - 0.25 * (band.bottom - band.top) && rows.length) {
      rows[rows.length - 1]!.push(s);
      band = { top: Math.min(band.top, s.y0), bottom: Math.max(band.bottom, s.y1) };
    } else {
      rows.push([s]);
      band = { top: s.y0, bottom: s.y1 };
    }
  }
  return rows.map((row) => {
    // The size most of the line is set in, by width: a superscript does not make a line small.
    const widths = new Map<number, number>();
    for (const s of row) tally(widths, Math.round(tall(s) * 4), wide(s));
    let size = 0;
    for (const [h, w] of widths) if (!size || w > widths.get(size)!) size = h;
    const across = row.slice().sort((p, q) => p.x0 - q.x0);
    let gap = 0;
    let reached = across[0]!.x1;
    for (const s of across) {
      gap = Math.max(gap, s.x0 - reached);
      reached = Math.max(reached, s.x1);
    }
    return {
      top: Math.min(...row.map((s) => s.y0)),
      bottom: Math.max(...row.map((s) => s.y1)),
      left: across[0]!.x0,
      right: reached,
      size: size / 4,
      gap,
    };
  });
}

/**
 * Where a block of prose is cut into its headings and paragraphs: before a
 * line set in another size, after a gap wider than its lines keep, and where
 * a line's edge says a paragraph begins (an indent, or a hanging one's first
 * line). The rows between lines, in pixels.
 */
export function proseCuts(lines: readonly Line[]): number[] {
  if (lines.length < 2) return [];
  const gaps = lines.slice(1).map((line, i) => line.top - lines[i]!.bottom);
  const size = median(lines.map((l) => l.size))!;
  const usual = median(gaps)!;
  // The edge most lines start at, to a quarter of an em.
  const step = Math.max(1, size / 4);
  const edges = new Map<number, number>();
  for (const l of lines) tally(edges, Math.round(l.left / step));
  const edge = commonest(edges)[0] * step;
  const flush = (l: Line) => Math.abs(l.left - edge) <= size * 0.35;
  const set = lines.filter(flush).length >= lines.length * 0.6;

  const differ = (a: Line, b: Line) => Math.max(a.size, b.size) / Math.max(1, Math.min(a.size, b.size)) >= 1.08;
  // One line smaller than the two it sits between, which agree: squeezed to fit, or mostly code, not a heading.
  const squeezed = (i: number) => i > 0 && i < lines.length - 1 && !differ(lines[i - 1]!, lines[i + 1]!)
    && lines[i]!.size < lines[i - 1]!.size;
  const cuts: number[] = [];
  for (let i = 1; i < lines.length; i++) {
    const a = lines[i - 1]!;
    const b = lines[i]!;
    const resized = differ(a, b) && !squeezed(i) && !squeezed(i - 1);
    const spaced = gaps[i - 1]! >= usual + size * 0.35;
    // A line off the edge after one on it starts a paragraph; so does a line back on it after two or more off it.
    const begins = set && Math.abs(b.left - edge) >= size * 0.8 && flush(a);
    const returns = set && flush(b) && !flush(a) && i >= 2 && !flush(lines[i - 2]!);
    if (resized || spaced || begins || returns) cuts.push((a.bottom + b.top) / 2);
  }
  // Lines that overlap put a cut above the one before it.
  return cuts.sort((p, q) => p - q);
}

/**
 * The page's text as ink: each span's own box, the blank between two spans
 * of one line no wider than a word space in their own size, and the blank
 * between a line and the next of its paragraph, which is what the page's
 * line spacing for that size leaves and a little more. Chinese punctuation
 * leaves half an em blank, a page's small print and its headlines share no
 * one gap, and a page set double-spaced parts its lines further than it
 * parts a chart from its caption: no one gap in pixels joins them all.
 */
export function paintText(mask: Uint8Array, W: number, H: number, spans: readonly Span[]): void {
  const level = spans.filter((s) => !turned(s));
  for (const s of spans) fill(mask, W, H, s.x0, s.y0, s.x1, s.y1);
  const byLeft = level.slice().sort((a, b) => a.x0 - b.x0);
  const tallest = level.reduce((most, s) => Math.max(most, tall(s)), 0);
  for (let i = 0; i < byLeft.length; i++) {
    const a = byLeft[i]!;
    for (let j = i + 1; j < byLeft.length; j++) {
      const b = byLeft[j]!;
      // Nothing lies between two that overlap across.
      if (b.x0 <= a.x1) continue;
      if (b.x0 - a.x1 > Math.max(tall(a), tall(b)) * 0.9) {
        // Sorted by their left edges, so no later span starts nearer, and none reaches further than the tallest could.
        if (b.x0 - a.x1 > tallest * 0.9) break;
        continue;
      }
      const top = Math.max(a.y0, b.y0);
      const bottom = Math.min(a.y1, b.y1);
      if (bottom - top >= 0.5 * Math.min(tall(a), tall(b))) fill(mask, W, H, a.x1, top, b.x0, bottom);
    }
  }
  const byTop = level.slice().sort((a, b) => a.y0 - b.y0);
  const pitches = linePitches(byTop);
  for (let i = 0; i < byTop.length; i++) {
    const a = byTop[i]!;
    // Set at the usual 1.2 where the page has too little of this size to say.
    const leading = Math.max((pitches.get(sizeKey(a)) ?? tall(a) * 1.2) - tall(a), 0) + tall(a) * 0.3;
    for (let j = i + 1; j < byTop.length; j++) {
      const b = byTop[j]!;
      if (b.y0 - a.y1 > leading) break;
      if (b.y0 < a.y0 + tall(a) * 0.5 || !sameSize(a, b) || !inColumn(a, b)) continue;
      fill(mask, W, H, Math.max(a.x0, b.x0), a.y1, Math.min(a.x1, b.x1), b.y0);
    }
  }
}
