// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { blockAt, detectBlocks, type PageBlock, type PageBox } from '../pageBlocks';
import type { PageInk } from '../pageInk';

const W = 400;
const H = 520;

/** A white page, with what a test draws on it: ink, and the text layer's boxes for the lines it writes. */
function page(paper: [number, number, number] = [255, 255, 255]) {
  const data = new Uint8ClampedArray(W * H * 4);
  for (let i = 0; i < W * H; i++) data.set([...paper, 255], i * 4);
  const text: PageBox[] = [];
  const fill = (x: number, y: number, w: number, h: number, colour: [number, number, number] = [20, 20, 20]) => {
    for (let py = y; py < y + h; py++) for (let px = x; px < x + w; px++) data.set([...colour, 255], (py * W + px) * 4);
  };
  return {
    ink: { width: W, height: H, data } satisfies PageInk,
    text,
    fill,
    /** Lines of text `size` tall from `y` down, `pitch` apart, each `widths[i]` wide from `x`. */
    lines(x: number, y: number, widths: number[], size = 6, pitch = 8) {
      widths.forEach((w, i) => {
        // Letters as dashes, so the ink has the gaps words have.
        for (let px = x; px < x + w; px += 5) fill(px, y + i * pitch + 1, 3, size - 2);
        text.push({ x: x / W, y: (y + i * pitch) / H, w: w / W, h: size / H });
      });
    },
  };
}

/** A block's box in pixels, rounded, with its kind. */
const px = (b: PageBlock) => ({ kind: b.kind, x: Math.round(b.x * W), y: Math.round(b.y * H), w: Math.round(b.w * W), h: Math.round(b.h * H) });

describe('detectBlocks', () => {
  it('reads a heading and the paragraphs under it as blocks of their own', () => {
    const p = page();
    p.lines(40, 40, [120], 10, 12);
    p.lines(40, 62, [320, 318, 320, 150]);
    p.lines(40, 106, [320, 319, 200]);
    const blocks = detectBlocks(p.ink, p.text).map(px);
    expect(blocks.map((b) => b.kind)).toEqual(['text', 'text', 'text']);
    expect(blocks.map((b) => [b.y, b.h])).toEqual([[40, 10], [62, 30], [106, 22]]);
  });

  it('cuts a run of lines at an indent that starts a paragraph', () => {
    const p = page();
    p.lines(40, 40, [320, 320, 320]);
    p.lines(52, 64, [308]);
    p.lines(40, 72, [320, 240]);
    const blocks = detectBlocks(p.ink, p.text).map(px);
    expect(blocks.map((b) => [b.y, b.h])).toEqual([[40, 23], [63, 23]]);
  });

  it('keeps two columns apart, and the heading across them from both', () => {
    const p = page();
    p.lines(40, 30, [320], 9, 12);
    const column = Array.from({ length: 12 }, () => 150);
    p.lines(40, 52, column);
    p.lines(210, 52, column);
    // A rule under the heading ties both columns into one piece of ink.
    p.fill(40, 46, 320, 1);
    const blocks = detectBlocks(p.ink, p.text).map(px);
    const columns = blocks.filter((b) => b.h > 60);
    expect(columns.map((b) => [b.x, b.w])).toEqual([[40, 148], [210, 148]]);
  });

  it('keeps the columns apart where the text layer says a line is wider than its words are', () => {
    const p = page();
    const column = Array.from({ length: 12 }, () => 150);
    p.lines(40, 52, column);
    p.lines(210, 52, column);
    // Each span's box runs a tenth past its words, into the gutter.
    const wide = p.text.map((t) => ({ ...t, w: t.w * 1.1 }));
    const blocks = detectBlocks(p.ink, wide).map(px);
    expect(blocks.map((b) => [b.x, b.w])).toEqual([[40, 148], [210, 148]]);
  });

  it('reads a drawing as a figure, with the labels set against it', () => {
    const p = page();
    // A plot's frame, its line, and the numbers down its side.
    p.fill(80, 60, 240, 1);
    p.fill(80, 180, 240, 1);
    p.fill(80, 60, 1, 120);
    p.fill(320, 60, 1, 121);
    for (let x = 90; x < 310; x++) p.fill(x, 170 - Math.round((x - 90) / 3), 2, 2, [30, 90, 200]);
    for (const y of [70, 110, 150]) p.lines(62, y, [12]);
    p.lines(40, 220, [320, 320, 180]);
    const blocks = detectBlocks(p.ink, p.text).map(px);
    expect(blocks.map((b) => b.kind)).toEqual(['figure', 'text']);
    expect(blocks[0]).toMatchObject({ x: 62, y: 60, w: 259 });
    // Its labels set a hundred times over, as faked bold is: the same drawing.
    const labels = p.text.slice(0, 3);
    const overprinted = [...Array.from({ length: 100 }, () => labels).flat(), ...p.text.slice(3)];
    expect(detectBlocks(p.ink, overprinted).map(px)).toEqual(blocks);
  });

  it('joins a row across its blank where a band of tint runs behind it', () => {
    const p = page();
    for (const [i, y] of [60, 72, 84].entries()) {
      if (i !== 1) p.fill(40, y - 2, 320, 10, [244, 244, 244]);
      p.lines(44, y, [70]);
      p.lines(300, y, [40]);
    }
    const blocks = detectBlocks(p.ink, p.text).map(px);
    expect(blocks).toHaveLength(1);
    expect(blocks[0]).toMatchObject({ x: 40, w: 320 });
  });

  it('does not take the shadow a scanner leaves along the paper for a frame around the page', () => {
    const p = page();
    p.fill(0, 0, W, 4, [120, 120, 120]);
    p.fill(0, 0, 5, H, [120, 120, 120]);
    // A scan has no text layer: the lines are ink alone, reaching the shadow at their left.
    for (let i = 0; i < 6; i++) p.fill(0, 60 + i * 8, 300, 5);
    const blocks = detectBlocks(p.ink, []).map(px);
    expect(blocks).toHaveLength(1);
    expect(blocks[0]).toMatchObject({ kind: 'figure', y: 60, h: 45 });
  });

  it('finds nothing on a blank page', () => {
    expect(detectBlocks(page().ink, [])).toEqual([]);
  });

  it('reads a page of thousands of marks without joining them a pair at a time for each join', () => {
    const { ink, fill } = page();
    // Grain on a scan, a scatter of points: marks near enough that many join, and each join once meant a new pass over every pair.
    let seed = 7;
    const next = () => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
    for (let i = 0; i < 3000; i++) fill(4 + Math.floor(next() * (W - 10)), 4 + Math.floor(next() * (H - 10)), 2, 2);
    const began = performance.now();
    const blocks = detectBlocks(ink, []);
    expect(performance.now() - began).toBeLessThan(1000);
    for (const b of blocks) expect(b.x >= 0 && b.y >= 0 && b.x + b.w <= 1 && b.y + b.h <= 1).toBe(true);
  });

  it('paints the words a page sets twice in one place once', () => {
    const p = page();
    p.lines(40, 40, [300, 300, 300, 180]);
    const once = detectBlocks(p.ink, p.text);
    // Bold faked by overprinting: every line there four thousand times over.
    const many = Array.from({ length: 4000 }, () => p.text).flat();
    const began = performance.now();
    expect(detectBlocks(p.ink, many).map(px)).toEqual(once.map(px));
    expect(performance.now() - began).toBeLessThan(1000);
  });
});

describe('blockAt', () => {
  it('picks the smallest block that holds the point', () => {
    const outer: PageBlock = { kind: 'figure', x: 0.1, y: 0.1, w: 0.8, h: 0.8 };
    const inner: PageBlock = { kind: 'text', x: 0.2, y: 0.2, w: 0.2, h: 0.1 };
    expect(blockAt([outer, inner], 0.25, 0.25)).toBe(inner);
    expect(blockAt([outer, inner], 0.7, 0.7)).toBe(outer);
    expect(blockAt([outer, inner], 0.95, 0.5)).toBeNull();
  });
});
