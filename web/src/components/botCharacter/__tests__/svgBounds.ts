/**
 * The painted bounds of an SVG subtree, measured from its markup (jsdom has
 * no `getBBox`): paths are flattened (lines, cubic and quadratic curves,
 * arcs), rects and circles taken whole, and each stroke widens its shape by
 * half its width. Transforms are not read; the accessories carry none.
 */
export interface Bounds {
  top: number;
  bottom: number;
  left: number;
  right: number;
}

type Pt = [number, number];

function arcPoints(from: Pt, rx: number, ry: number, rot: number, large: boolean, sweep: boolean, to: Pt): Pt[] {
  // SVG's endpoint-to-centre conversion (SVG 2, appendix B.2.4).
  const phi = (rot * Math.PI) / 180;
  const [cos, sin] = [Math.cos(phi), Math.sin(phi)];
  const dx = (from[0] - to[0]) / 2;
  const dy = (from[1] - to[1]) / 2;
  const x1 = cos * dx + sin * dy;
  const y1 = -sin * dx + cos * dy;
  let [a, b] = [Math.abs(rx), Math.abs(ry)];
  const scale = (x1 * x1) / (a * a) + (y1 * y1) / (b * b);
  if (scale > 1) [a, b] = [a * Math.sqrt(scale), b * Math.sqrt(scale)];
  const num = a * a * b * b - a * a * y1 * y1 - b * b * x1 * x1;
  const k = (large === sweep ? -1 : 1) * Math.sqrt(Math.max(0, num / (a * a * y1 * y1 + b * b * x1 * x1)));
  const cx1 = (k * a * y1) / b;
  const cy1 = (-k * b * x1) / a;
  const cx = cos * cx1 - sin * cy1 + (from[0] + to[0]) / 2;
  const cy = sin * cx1 + cos * cy1 + (from[1] + to[1]) / 2;
  const angle = (ux: number, uy: number, vx: number, vy: number) => Math.atan2(ux * vy - uy * vx, ux * vx + uy * vy);
  const t1 = angle(1, 0, (x1 - cx1) / a, (y1 - cy1) / b);
  let dt = angle((x1 - cx1) / a, (y1 - cy1) / b, (-x1 - cx1) / a, (-y1 - cy1) / b);
  if (!sweep && dt > 0) dt -= 2 * Math.PI;
  if (sweep && dt < 0) dt += 2 * Math.PI;
  return Array.from({ length: 65 }, (_, i) => {
    const t = t1 + (dt * i) / 64;
    return [cx + a * Math.cos(t) * cos - b * Math.sin(t) * sin, cy + a * Math.cos(t) * sin + b * Math.sin(t) * cos];
  });
}

function pathPoints(d: string): Pt[] {
  const tokens = d.match(/[a-zA-Z]|-?(?:\d+\.?\d*|\.\d+)(?:e-?\d+)?/g) ?? [];
  const pts: Pt[] = [];
  let at: Pt = [0, 0];
  let start: Pt = [0, 0];
  let cmd = '';
  let i = 0;
  const num = () => Number(tokens[i++]);
  while (i < tokens.length) {
    if (/[a-zA-Z]/.test(tokens[i])) cmd = tokens[i++];
    const rel = cmd === cmd.toLowerCase();
    const ox = rel ? at[0] : 0;
    const oy = rel ? at[1] : 0;
    switch (cmd.toUpperCase()) {
      case 'M': at = [ox + num(), oy + num()]; start = at; pts.push(at); cmd = rel ? 'l' : 'L'; break;
      case 'L': at = [ox + num(), oy + num()]; pts.push(at); break;
      case 'H': at = [ox + num(), at[1]]; pts.push(at); break;
      case 'V': at = [at[0], (rel ? at[1] : 0) + num()]; pts.push(at); break;
      case 'C': case 'Q': {
        const n = cmd.toUpperCase() === 'C' ? 3 : 2;
        const ctrl: Pt[] = [at];
        for (let j = 0; j < n; j++) ctrl.push([ox + num(), oy + num()]);
        for (let s = 1; s <= 64; s++) {
          let row = ctrl;
          while (row.length > 1) row = row.slice(1).map((p, j) => [row[j][0] + (p[0] - row[j][0]) * (s / 64), row[j][1] + (p[1] - row[j][1]) * (s / 64)]);
          pts.push(row[0]);
        }
        at = ctrl[n];
        break;
      }
      case 'A': {
        const [rx, ry, rot, large, sweep] = [num(), num(), num(), num(), num()];
        const to: Pt = [ox + num(), oy + num()];
        pts.push(...arcPoints(at, rx, ry, rot, !!large, !!sweep, to));
        at = to;
        break;
      }
      case 'Z': at = start; break;
      default: throw new Error(`unread path command ${cmd}`);
    }
  }
  return pts;
}

const attr = (el: Element, name: string) => Number(el.getAttribute(name) ?? 0);

/** The painted bounds of everything drawn under `root`. */
export function paintedBounds(root: Element): Bounds {
  const box: Bounds = { top: Infinity, bottom: -Infinity, left: Infinity, right: -Infinity };
  const add = ([x, y]: Pt, pad: number) => {
    box.top = Math.min(box.top, y - pad);
    box.bottom = Math.max(box.bottom, y + pad);
    box.left = Math.min(box.left, x - pad);
    box.right = Math.max(box.right, x + pad);
  };
  for (const el of root.querySelectorAll('path, rect, circle, ellipse')) {
    const style = (el as SVGElement).style;
    const stroked = !!style.stroke && style.stroke !== 'none';
    const pad = stroked ? Number.parseFloat(style.strokeWidth || '1') / 2 : 0;
    if (el.tagName === 'path') {
      for (const p of pathPoints(el.getAttribute('d') ?? '')) add(p, pad);
    } else if (el.tagName === 'rect') {
      const [x, y] = [attr(el, 'x'), attr(el, 'y')];
      add([x, y], pad);
      add([x + attr(el, 'width'), y + attr(el, 'height')], pad);
    } else {
      const [cx, cy] = [attr(el, 'cx'), attr(el, 'cy')];
      const [rx, ry] = el.tagName === 'circle' ? [attr(el, 'r'), attr(el, 'r')] : [attr(el, 'rx'), attr(el, 'ry')];
      add([cx - rx, cy - ry], pad);
      add([cx + rx, cy + ry], pad);
    }
  }
  return box;
}
