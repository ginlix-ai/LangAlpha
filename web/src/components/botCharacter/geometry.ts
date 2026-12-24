/**
 * Where each body puts its parts, on a 100 by 100 stage that stands on y 90.
 * `top` is the crown accessories sit on, `ey` the eyes' line, `sp` half the
 * space between the eyes, `hw` half the head's width at the eyes.
 */
import type { BotShape } from './look';

export interface ShapeGeometry {
  d: string;
  top: number;
  ey: number;
  sp: number;
  hw: number;
}

export const SHAPES: Record<BotShape, ShapeGeometry> = {
  pebble: { d: 'M50 20C75 20 87 36 87 57C87 78 71 89 50 89C29 89 13 78 13 57C13 36 25 20 50 20Z', top: 20, ey: 54, sp: 12, hw: 37 },
  bean: { d: 'M33 21C49 13 70 18 79 31C89 45 88 68 78 80C66 93 38 92 25 80C13 69 14 31 33 21Z', top: 17, ey: 52, sp: 12, hw: 36 },
  drop: { d: 'M50 12C60 28 84 42 84 63C84 81 69 90 50 90C31 90 16 81 16 63C16 42 40 28 50 12Z', top: 13, ey: 60, sp: 12, hw: 33 },
  capsule: { d: 'M50 12C64 12 74 22 74 36V66C74 80 64 90 50 90C36 90 26 80 26 66V36C26 22 36 12 50 12Z', top: 12, ey: 42, sp: 9.5, hw: 24 },
  block: { d: 'M36 20H64C77 20 84 27 84 40V70C84 83 77 89 64 89H36C23 89 16 83 16 70V40C16 27 23 20 36 20Z', top: 20, ey: 52, sp: 12, hw: 34 },
  cloud: { d: 'M30 88C16 88 10 74 17 64C9 52 18 38 31 41C34 27 52 22 61 32C73 25 88 36 84 50C94 57 91 76 79 80C77 87 70 89 64 88Z', top: 27, ey: 60, sp: 12, hw: 36 },
  gem: { d: 'M44 17Q50 13 56 17L79 30Q84 33 84 39V63Q84 69 79 72L56 85Q50 89 44 85L21 72Q16 69 16 63V39Q16 33 21 30Z', top: 15, ey: 52, sp: 11.5, hw: 34 },
  tri: { d: 'M50 18C57 18 88 72 85 81C82 90 18 90 15 81C12 72 43 18 50 18Z', top: 18, ey: 66, sp: 9.5, hw: 24 },
};

/** The panda kit's ears: half the distance between them, and their height. */
export const EARS: Record<BotShape, [dx: number, y: number]> = {
  pebble: [24, 27], bean: [22, 24], drop: [15, 36], capsule: [17, 20],
  block: [25, 24], cloud: [22, 37], gem: [22, 23], tri: [12, 38],
};

/** Where a hat's brim sits on each body, and its half width. */
export const CAP: Record<BotShape, [y: number, w: number]> = {
  pebble: [31, 31], bean: [28, 30], drop: [40, 24], capsule: [27, 23],
  block: [29, 34], cloud: [43, 31], gem: [29, 31], tri: [46, 15],
};
