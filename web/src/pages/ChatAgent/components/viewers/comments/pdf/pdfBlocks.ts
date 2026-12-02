/**
 * A PDF page's blocks as the comment layer picks them. They are read off the
 * page's own canvas and text layer once those are drawn (`pageBlocks`), kept
 * until the page is drawn again (a zoom, a resize), and each comes with the
 * words the text layer holds inside it. A page not drawn yet has none: a
 * click there picks nothing, and a drag still draws a box.
 */
import type { Caret } from '../glyphs';
import { MAX_SELECTION, clip, squash } from '../spotKit';
import type { Edges } from '../spotStrategy';
import { blockAt, detectBlocks, type PageBlock, type PageBox } from './pageBlocks';
import { inkOf, type PageInk } from './pageInk';
import { RTL, onceEach, wordsByPlace, wordsOfSpans } from './pdfWords';

const LAYER = '.textLayer';

/** A page as it was last read: what it was drawn on, and what was found. */
interface Reading {
  canvas: HTMLCanvasElement;
  width: number;
  height: number;
  /** The page's pixels as read, kept for when its words arrive after them: the canvas is not read twice. */
  ink: PageInk | null;
  /** The text layer, once every word of it is laid out. */
  layer: Element | null;
  /** The mark that ends the layer's words. A redraw makes a new one in the same layer, which a zoom past the canvas's largest size shows no other way. */
  end: Element | null;
  blocks: PageBlock[];
  /** Each span of the layer that holds words, by its box as fractions of the page. */
  spans: Map<Element, PageBox>;
  /** A block's words, read when it is first asked for. */
  quotes: Map<PageBlock, string>;
}

export interface PickedBlock {
  kind: PageBlock['kind'];
  /** Where it is now, in client coordinates. */
  edges: Edges;
  /** The words inside it; none in a picture, or on a scanned page. */
  quote: string;
}

function drawnCanvas(slot: Element): HTMLCanvasElement | null {
  const canvas = slot.querySelector('canvas');
  // react-pdf hides the canvas while pdf.js paints it, and a canvas being painted reads half a page.
  return canvas && canvas.width > 0 && canvas.height > 0 && canvas.style.visibility !== 'hidden' ? canvas : null;
}

/** The mark pdf.js ends a text layer with once its words are laid out. */
function drawnEnd(slot: Element): Element | null {
  return slot.querySelector(`${LAYER} > .endOfContent`);
}

function spansOf(layer: Element): Map<Element, PageBox> {
  const spans = new Map<Element, PageBox>();
  const page = layer.getBoundingClientRect();
  if (!page.width || !page.height) return spans;
  for (const span of layer.querySelectorAll('span')) {
    // A span of spans is pdf.js's marked content; the words are in its leaves.
    if (span.firstElementChild || !span.textContent?.trim()) continue;
    const r = span.getBoundingClientRect();
    if (!r.width || !r.height) continue;
    spans.set(span, { x: (r.left - page.left) / page.width, y: (r.top - page.top) / page.height, w: r.width / page.width, h: r.height / page.height });
  }
  return spans;
}

/** Whether the middle of `box` is in `block`. */
function within(block: PageBox, box: PageBox): boolean {
  const cx = box.x + box.w / 2;
  const cy = box.y + box.h / 2;
  return cx >= block.x && cx <= block.x + block.w && cy >= block.y && cy <= block.y + block.h;
}

/** What runs left to right inside such a line: a digit of any script, Arabic-Indic ones too, and a letter set left to right. */
const runsForward = (c: string) => /\p{Nd}/u.test(c) || (/\p{L}/u.test(c) && !RTL.test(c));
/** Whether character `i` of `data` separates two digits, as the point in 12.5 or the comma in 1,000: it runs with the number. */
const inNumber = (data: string, i: number) => /[.,:/\u066B\u066C]/.test(data[i]!) && /\p{Nd}/u.test(data[i - 1] ?? '') && /\p{Nd}/u.test(data[i + 1] ?? '');

/**
 * The offset in `text` of the place nearest `x`: between two characters once
 * `x` is past the middle of the first. Measured, not asked of the browser's
 * caret: while a press selects, the layer's `.endOfContent` lies over its
 * words. Words set left to right are searched by halves. A line holding
 * right-to-left letters is measured a character at a time, since a number or
 * a Latin name inside it runs the other way and no order holds across it.
 */
export function offsetAt(text: Text, x: number): number {
  const range = document.createRange();
  const boxOf = (i: number) => {
    range.setStart(text, i);
    range.setEnd(text, i + 1);
    return range.getBoundingClientRect();
  };
  if (RTL.test(text.data)) {
    const rtl = !!text.parentElement && getComputedStyle(text.parentElement).direction === 'rtl';
    let at = -1;
    let least = Infinity;
    let before = false;
    for (let i = 0; i < text.data.length; i++) {
      const r = boxOf(i);
      if (!r.width) continue;
      const away = Math.max(r.left - x, x - r.right, 0);
      if (away >= least) continue;
      const char = text.data[i]!;
      // What is neither (a space, a comma) runs the way its line does.
      const backwards = !runsForward(char) && !inNumber(text.data, i) && (rtl || RTL.test(char));
      const middle = r.left + r.width / 2;
      [at, least, before] = [i, away, backwards ? x > middle : x < middle];
    }
    return at < 0 ? 0 : before ? at : at + 1;
  }
  let low = 0;
  let high = text.data.length;
  while (low < high) {
    const mid = (low + high) >> 1;
    const r = boxOf(mid);
    if (x < r.left + r.width / 2) high = mid;
    else low = mid + 1;
  }
  return low;
}

export type PdfBlocks = ReturnType<typeof pdfBlocks>;

export function pdfBlocks() {
  // By the canvas, which leaves with its page: a long document scrolled through keeps no page it no longer shows.
  const read = new WeakMap<HTMLCanvasElement, Reading>();
  // react-pdf sizes and hides a canvas each time it paints one, the same size or not (another document reloaded
  // in place, a zoom past its largest): what was read off it before goes with that paint.
  const repainted = new MutationObserver((records) => {
    for (const r of records) if (r.target instanceof HTMLCanvasElement) read.delete(r.target);
  });

  const readingOf = (slot: Element): Reading | null => {
    const canvas = drawnCanvas(slot);
    if (!canvas) return null;
    const end = drawnEnd(slot);
    // Words still being laid out: a block read now would have none, and a press in it would select nothing.
    if (!end && slot.querySelector(LAYER)) return null;
    const layer = end?.parentElement ?? null;
    const had = read.get(canvas);
    const drawn = had && had.width === canvas.width && had.height === canvas.height ? had : null;
    if (drawn && drawn.end === end) return drawn;
    const ink = drawn ? drawn.ink : inkOf(canvas);
    const spans = layer ? spansOf(layer) : new Map<Element, PageBox>();
    const reading: Reading = {
      canvas, width: canvas.width, height: canvas.height, ink, layer, end, spans,
      blocks: ink ? detectBlocks(ink, [...spans.values()]) : [],
      quotes: new Map(),
    };
    read.set(canvas, reading);
    repainted.observe(canvas, { attributes: true, attributeFilter: ['width', 'height', 'style'] });
    return reading;
  };

  const quoteOf = (reading: Reading, block: PageBlock): string => {
    let quote = reading.quotes.get(block);
    if (quote === undefined) {
      const held = new Map(onceEach([...reading.spans].filter(([, box]) => within(block, box))));
      // A chart or a table by where its words are: the layer holds them in the order they were drawn.
      const words = reading.layer && block.kind === 'text'
        ? wordsOfSpans(reading.layer, held)
        : wordsByPlace([...held].map(([span, box]) => ({ text: span.textContent ?? '', box })));
      quote = clip(squash(words), MAX_SELECTION);
      reading.quotes.set(block, quote);
    }
    return quote;
  };

  return {
    /**
     * The place in the page's words nearest (x, y), in client coordinates,
     * among the words of the block there, or on blank paper of the block
     * `from` is in, so a selection dragged into a margin stays in its own
     * column: in the span level with the point and nearest it across, else
     * in the nearest line. Past a span's end is its end.
     */
    caretNear(slot: Element, x: number, y: number, from?: Node): Caret | null {
      const reading = readingOf(slot);
      const page = reading?.canvas.getBoundingClientRect();
      if (!reading || !page?.width || !page.height) return null;
      const began = from?.parentElement ? reading.spans.get(from.parentElement) : undefined;
      const block = blockAt(reading.blocks, (x - page.left) / page.width, (y - page.top) / page.height)
        ?? (began ? blockAt(reading.blocks, began.x + began.w / 2, began.y + began.h / 2) : null);
      let best: Element | null = null;
      let least = [Infinity, Infinity];
      for (const [span, box] of reading.spans) {
        if (block && !within(block, box)) continue;
        const width = box.w * page.width;
        const height = box.h * page.height;
        // Text set up the page (a margin stamp) is level with every line beside it. One character alone is as tall and as narrow, and is not.
        if (height > 2 * width && (span.textContent?.trim().length ?? 0) > 1) continue;
        const left = page.left + box.x * page.width;
        const top = page.top + box.y * page.height;
        const dx = Math.max(left - x, x - (left + width), 0);
        const dy = Math.max(top - y, y - (top + height), 0);
        if (dy < least[0]! - 1 || (dy <= least[0]! + 1 && dx < least[1]!)) [best, least] = [span, [Math.min(dy, least[0]!), dx]];
      }
      const text = best && [...best.childNodes].find((n): n is Text => n instanceof Text && n.data.length > 0);
      return text ? { node: text, offset: offsetAt(text, x) } : null;
    },

    /** The block of the page in `slot` at (x, y), in client coordinates, or null where the page has none there. */
    at(slot: Element, x: number, y: number): PickedBlock | null {
      const reading = readingOf(slot);
      const page = reading?.canvas.getBoundingClientRect();
      if (!reading || !page?.width || !page.height) return null;
      const block = blockAt(reading.blocks, (x - page.left) / page.width, (y - page.top) / page.height);
      if (!block) return null;
      const left = page.left + block.x * page.width;
      const top = page.top + block.y * page.height;
      return {
        kind: block.kind,
        edges: { left, top, right: left + block.w * page.width, bottom: top + block.h * page.height },
        quote: quoteOf(reading, block),
      };
    },
    dispose() {
      repainted.disconnect();
    },
  };
}
