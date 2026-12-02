/**
 * A PDF page's words as a reader reads them, off a text layer whose spans
 * pdf.js lays one by one: a range of them, the spans a block holds, and a
 * chart's or a table's by where they sit.
 */
import type { PageBox } from './pageBlocks';
import { seenText } from './seenText';

/**
 * A character of a script written without spaces between its words: Han,
 * kana, CJK punctuation and full-width forms (CSS Text's East Asian wide
 * characters, Hangul left out, since Korean spaces its words).
 */
const UNSPACED = /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\u3000-\u303f\u30fc\uff00-\uffef]/u;

/** A letter set right to left: Hebrew, Arabic and the scripts beside them. */
export const RTL = /[\u0590-\u08FF\uFB1D-\uFDFF\uFE70-\uFEFC]/;

/** Whether a row of spans reads right to left: more of its letters are set that way than the other, its digits left out. */
function readsBackwards(row: readonly { text: string }[]): boolean {
  let back = 0;
  let forward = 0;
  for (const { text } of row) {
    for (const c of text) {
      // Letters alone: a digit, Arabic-Indic ones too, runs left to right in either.
      if (!/\p{L}/u.test(c)) continue;
      if (RTL.test(c)) back++;
      else forward++;
    }
  }
  return back > forward;
}

/**
 * What a line break between `before` and `after` reads as: nothing between
 * two characters of a script with no spaces between its words, as CSS
 * collapses a segment break there, else a space. Each side's own character
 * decides, so a break between Han and Latin is a space.
 */
function lineBreak(before: string, after: string): string {
  const last = String.fromCodePoint(before.codePointAt(before.length - 1) ?? 32);
  const tail = before.length > 1 && /[\udc00-\udfff]/.test(last) ? before.slice(-2) : last;
  const first = String.fromCodePoint(after.codePointAt(0) ?? 32);
  return UNSPACED.test(tail) && UNSPACED.test(first) ? '' : ' ';
}

/** How near two copies of a span sit, as a share of the page, to be one set twice. */
const OVERPRINT = 0.002;

/**
 * `spans` with each set twice in one place left once: bold faked by printing
 * the same words again a hair to one side, which pdf.js lays as two spans.
 */
export function onceEach<E extends Element>(spans: readonly (readonly [E, PageBox])[]): [E, PageBox][] {
  const placed = new Map<string, PageBox[]>();
  const kept: [E, PageBox][] = [];
  for (const [span, box] of spans) {
    const text = span.textContent ?? '';
    const copies = placed.get(text) ?? [];
    const near = (b: PageBox) => Math.abs(b.x - box.x) <= OVERPRINT && Math.abs(b.y - box.y) <= OVERPRINT
      && Math.abs(b.w - box.w) <= OVERPRINT && Math.abs(b.h - box.h) <= OVERPRINT;
    if (copies.some(near)) continue;
    placed.set(text, [...copies, box]);
    kept.push([span, box]);
  }
  return kept;
}

/**
 * The words in a range as a reader reads them (`seenText`). pdf.js ends a
 * line with a `<br>` rather than a space, which `Range.toString` drops, so
 * two lines' words would run together in what the agent reads; between two
 * Chinese or Japanese characters the break is no space at all. A quote saved
 * with a space there is found all the same, since quotes are compared with
 * every space dropped (`normal`).
 */
export function wordsIn(range: Range): string {
  const root = range.commonAncestorContainer;
  if (root instanceof Text) return seenText(root.data.slice(range.startOffset, range.endOffset));
  // Text read so far, and a break waiting for the text after it.
  let out = '';
  let broken = false;
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT);
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    if (!range.intersectsNode(n)) continue;
    if (n instanceof Text) {
      const from = n === range.startContainer ? range.startOffset : 0;
      const to = n === range.endContainer ? range.endOffset : n.data.length;
      const text = seenText(n.data.slice(from, to));
      if (!text) continue;
      if (broken) out += lineBreak(out, text);
      broken = false;
      out += text;
    } else if ((n as Element).localName === 'br') {
      broken = true;
    }
  }
  // A break with nothing after it still ends the line.
  return broken ? `${out} ` : out;
}

/** A blank a reader sees between two spans of one line: wider than a sliver of their height. */
function blankBetween(a: PageBox, b: PageBox): boolean {
  return Math.max(b.x - (a.x + a.w), a.x - (b.x + b.w)) > 0.15 * Math.min(a.h, b.h);
}

/**
 * The words of `spans`, each with its box on the page, in the layer's order,
 * as `wordsIn` reads a range: what a block of text picked on the page
 * quotes. Its spans need not follow one another in the layer (a table's
 * cells, a column beside another), so two with a blank between them and no
 * space of their own are parted by one.
 */
export function wordsOfSpans(layer: Element, spans: ReadonlyMap<Element, PageBox>): string {
  let out = '';
  let broken = false;
  let last: { span: Element; box: PageBox } | null = null;
  const walker = document.createTreeWalker(layer, NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT);
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    if (n instanceof Text) {
      const span = n.parentElement;
      const box = span && spans.get(span);
      if (!span || !box) continue;
      const text = seenText(n.data);
      if (!text) continue;
      if (out && broken) out += lineBreak(out, text);
      else if (out && last && last.span !== span && !/\s$/.test(out) && !/^\s/.test(text)) {
        // On another line with no break between them in the layer, or apart on one.
        if (Math.abs(last.box.y - box.y) > 0.5 * Math.min(last.box.h, box.h) || blankBetween(last.box, box)) out += lineBreak(out, text);
      }
      broken = false;
      last = { span, box };
      out += text;
    } else if ((n as Element).localName === 'br') {
      broken = true;
    }
  }
  return out;
}

/**
 * The words of spans as they sit on the page, row by row from the top and
 * left to right in each: how a chart or a table reads, whose spans the layer
 * holds in the order they were drawn (every axis label, then the title).
 */
export function wordsByPlace(spans: readonly { text: string; box: PageBox }[]): string {
  const rows: (typeof spans[number])[][] = [];
  for (const span of spans.slice().sort((a, b) => a.box.y + a.box.h / 2 - (b.box.y + b.box.h / 2))) {
    const row = rows[rows.length - 1];
    const first = row?.[0];
    if (row && first && span.box.y + span.box.h / 2 < first.box.y + first.box.h) row.push(span);
    else rows.push([span]);
  }
  let out = '';
  for (const row of rows) {
    let last: (typeof spans[number]) | null = null;
    const way = readsBackwards(row) ? -1 : 1;
    for (const span of row.sort((a, b) => way * (a.box.x - b.box.x))) {
      const text = seenText(span.text);
      if (!text) continue;
      if (out && !last) out += lineBreak(out, text);
      else if (last && !/\s$/.test(out) && !/^\s/.test(text) && blankBetween(last.box, span.box)) out += ' ';
      out += text;
      last = span;
    }
  }
  return out;
}
