/**
 * A PDF page's pixels read as ink on paper, and the boxes cut from them:
 * what `pageBlocks` joins into the page's blocks. Shapes only, at a size
 * where a line of text is a few pixels tall.
 */

/** A page's pixels, RGBA, small: detection reads shapes, not letters. */
export interface PageInk {
  width: number;
  height: number;
  data: ArrayLike<number>;
}

/** How long the page's longer side is read at, in pixels: a line of 10pt text is about 7 tall. */
const INK_SIDE = 600;
/** How far a pixel's three channels are from the paper's, together, before it is ink. */
const INK = 36;
/** How far in from the page's edge a scanner's shadow reaches, as a share of the page's longer side. */
const EDGE_SHADOW = 0.03;

/** A box of whole pixels, its far edges included. */
export interface Px {
  x0: number;
  y0: number;
  x1: number;
  y1: number;
  /** The ink in it, in pixels, as its component was read: the sum of both in a box joined from two, and none in one cut by hand. */
  n: number;
}

/** The page's pixels, its longer side `INK_SIDE`, or null for a canvas with nothing drawn or one the page may not read. */
export function inkOf(canvas: HTMLCanvasElement): PageInk | null {
  if (!canvas.width || !canvas.height) return null;
  const scale = Math.min(1, INK_SIDE / Math.max(canvas.width, canvas.height));
  const width = Math.max(1, Math.round(canvas.width * scale));
  const height = Math.max(1, Math.round(canvas.height * scale));
  const small = canvas.ownerDocument.createElement('canvas');
  small.width = width;
  small.height = height;
  const ctx = small.getContext('2d', { willReadFrequently: true });
  if (!ctx) return null;
  // Averaged down, so a hairline stays a faint line rather than vanishing between samples.
  ctx.imageSmoothingQuality = 'high';
  try {
    ctx.drawImage(canvas, 0, 0, width, height);
    return { width, height, data: ctx.getImageData(0, 0, width, height).data };
  } catch {
    return null;
  }
}

export type Colour = [number, number, number];

/**
 * The commonest colour among the pixels `counts` takes (all of them, left
 * out): the paper's colour, or a panel's. `share` is how many of them are
 * about that colour, and `flat` how many are exactly it, which a page drawn
 * from a file mostly is and a scan, with its grain, is not. The colour is the
 * exact one, so a tint a shade off the paper is not averaged into it.
 */
export function groundOf({ width, height, data }: PageInk, counts?: (i: number) => boolean): { colour: Colour; share: number; flat: number } {
  const n = width * height;
  const coarse = (at: number) => ((data[at]! >> 4) << 8) | ((data[at + 1]! >> 4) << 4) | (data[at + 2]! >> 4);
  const fine = (at: number) => ((data[at]! & 15) << 8) | ((data[at + 1]! & 15) << 4) | (data[at + 2]! & 15);
  const most = (bins: Int32Array) => {
    let top = 0;
    for (let b = 1; b < bins.length; b++) if (bins[b]! > bins[top]!) top = b;
    return top;
  };
  const bins = new Int32Array(4096);
  let all = 0;
  for (let i = 0; i < n; i++) {
    if (counts && !counts(i)) continue;
    bins[coarse(i * 4)]! += 1;
    all += 1;
  }
  if (!all) return { colour: [255, 255, 255], share: 0, flat: 0 };
  const top = most(bins);
  const within = new Int32Array(4096);
  for (let i = 0; i < n; i++) if (!(counts && !counts(i)) && coarse(i * 4) === top) within[fine(i * 4)]! += 1;
  const exact = most(within);
  const colour: Colour = [((top >> 8) << 4) | (exact >> 8), (((top >> 4) & 15) << 4) | ((exact >> 4) & 15), ((top & 15) << 4) | (exact & 15)];
  return { colour, share: bins[top]! / all, flat: within[exact]! / all };
}

/** How far pixel `i` is from `colour`, its three channels together. */
export function farFrom(data: ArrayLike<number>, i: number, [r, g, b]: Colour): number {
  return Math.abs(data[i * 4]! - r) + Math.abs(data[i * 4 + 1]! - g) + Math.abs(data[i * 4 + 2]! - b);
}

export function isInk(data: ArrayLike<number>, i: number, ground: Colour): boolean {
  return farFrom(data, i, ground) > INK;
}

/**
 * Clears the ink that runs in from an edge of the page and ends within
 * `depth` of it: the shadow a scanner leaves along the paper's edge, which
 * would tie everything it touches into one frame. What bleeds off the page
 * (a photo, a band) runs further in and stays.
 */
function peelEdges(mask: Uint8Array, W: number, H: number, depth: number): void {
  const peel = (start: number, step: number, length: number) => {
    let run = 0;
    while (run < length && mask[start + run * step]) run += 1;
    if (run <= depth) for (let k = 0; k < run; k++) mask[start + k * step] = 0;
  };
  for (let y = 0; y < H; y++) {
    peel(y * W, 1, W);
    peel(y * W + W - 1, -1, W);
  }
  for (let x = 0; x < W; x++) {
    peel(x, W, H);
    peel((H - 1) * W + x, -W, H);
  }
}

/** The page's ink against `paper`, one byte a pixel, less the shadow along a scan's edges. */
export function inkMask(ink: PageInk, paper: Colour): Uint8Array {
  const { width: W, height: H } = ink;
  const mask = new Uint8Array(W * H);
  for (let i = 0; i < mask.length; i++) if (isInk(ink.data, i, paper)) mask[i] = 1;
  peelEdges(mask, W, H, Math.round(Math.max(W, H) * EDGE_SHADOW));
  return mask;
}

/** `src` with every gap of at most `gap` pixels between ink filled, along rows or along columns. */
export function smear(src: Uint8Array, W: number, H: number, across: boolean, gap: number): Uint8Array {
  const out = new Uint8Array(src);
  const lines = across ? H : W;
  const length = across ? W : H;
  const step = across ? 1 : W;
  for (let line = 0; line < lines; line++) {
    const start = across ? line * W : line;
    let last = -1;
    for (let k = 0; k < length; k++) {
      if (!src[start + k * step]) continue;
      if (last >= 0 && k - last - 1 <= gap) for (let f = last + 1; f < k; f++) out[start + f * step] = 1;
      last = k;
    }
  }
  return out;
}

/** The connected runs of ink in `mask`, each by its box and its size; `labels`, given, takes each pixel's component, counted from 1. */
export function components(mask: Uint8Array, W: number, H: number, labels?: Int32Array): Px[] {
  const seen = new Uint8Array(mask.length);
  const stack: number[] = [];
  const out: Px[] = [];
  for (let i = 0; i < mask.length; i++) {
    if (!mask[i] || seen[i]) continue;
    const c: Px = { x0: W, y0: H, x1: 0, y1: 0, n: 0 };
    stack.push(i);
    seen[i] = 1;
    while (stack.length) {
      const j = stack.pop()!;
      const x = j % W;
      const y = (j - x) / W;
      c.n += 1;
      if (labels) labels[j] = out.length + 1;
      if (x < c.x0) c.x0 = x;
      if (x > c.x1) c.x1 = x;
      if (y < c.y0) c.y0 = y;
      if (y > c.y1) c.y1 = y;
      if (x > 0 && mask[j - 1] && !seen[j - 1]) { seen[j - 1] = 1; stack.push(j - 1); }
      if (x < W - 1 && mask[j + 1] && !seen[j + 1]) { seen[j + 1] = 1; stack.push(j + 1); }
      if (y > 0 && mask[j - W] && !seen[j - W]) { seen[j - W] = 1; stack.push(j - W); }
      if (y < H - 1 && mask[j + W] && !seen[j + W]) { seen[j + W] = 1; stack.push(j + W); }
    }
    out.push(c);
  }
  return out;
}

/** Fills `mask` from (x0, y0) up to (x1, y1), each edge at its nearest pixel, kept to the page. */
export function fill(mask: Uint8Array, W: number, H: number, x0: number, y0: number, x1: number, y1: number): void {
  const left = Math.max(0, Math.round(x0));
  const right = Math.min(W - 1, Math.round(x1) - 1);
  for (let y = Math.max(0, Math.round(y0)); y <= Math.min(H - 1, Math.round(y1) - 1); y++) {
    for (let x = left; x <= right; x++) mask[y * W + x] = 1;
  }
}

export const widthOf = (c: Px) => c.x1 - c.x0 + 1;
export const heightOf = (c: Px) => c.y1 - c.y0 + 1;
export const areaOf = (c: Px) => widthOf(c) * heightOf(c);

/** How far two boxes overlap across, and down, in pixels; nothing or less where they stand apart. */
export const overlapAcross = (a: Px, b: Px) => Math.min(a.x1, b.x1) - Math.max(a.x0, b.x0) + 1;
export const overlapDown = (a: Px, b: Px) => Math.min(a.y1, b.y1) - Math.max(a.y0, b.y0) + 1;

/** The pixels two boxes share. */
export function shared(a: Px, b: Px): number {
  const w = overlapAcross(a, b);
  const h = overlapDown(a, b);
  return w > 0 && h > 0 ? w * h : 0;
}

export function joined(a: Px, b: Px): Px {
  return { x0: Math.min(a.x0, b.x0), y0: Math.min(a.y0, b.y0), x1: Math.max(a.x1, b.x1), y1: Math.max(a.y1, b.y1), n: a.n + b.n };
}
