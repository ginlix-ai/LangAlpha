import type { PriceBar } from './priceDisplay';

type Shape = { i: number; y: number; color: string } & (
  | { type: 'mark'; text: string }
  | { type: 'line' | 'zone'; j: number; z: number; width: number }
);
export type Drawing = { colors: Map<number, string>; shapes: Shape[] };

// Treat the result as untrusted. Only finite coordinates, known bars, bounded
// labels and literal hex colors reach the chart.
export function readDrawing(result: unknown, count: number): Drawing {
  const commands = (result as { commands?: unknown })?.commands;
  if (!Array.isArray(commands) || commands.length > 6000) throw Error('Invalid drawing output.');
  const colors = new Map<number, string>();
  const shapes: Shape[] = [];
  const index = (n: unknown): n is number => typeof n === 'number' && Number.isInteger(n) && n >= 0 && n < count;
  const color = (c: unknown): c is string => typeof c === 'string' && /^#[a-f0-9]{6}$/i.test(c);
  const price = (p: unknown): p is number => typeof p === 'number' && Number.isFinite(p) && Math.abs(p) <= 1e12;
  for (const [k, command] of commands.entries()) {
    const [type, i, y, j, z, c, width] = Array.isArray(command) ? command : [];
    if (index(i) && type === 'paint' && color(y)) colors.set(i, y);
    else if (index(i) && type === 'mark' && price(y) && color(j) && typeof z === 'string' && z.length <= 32) {
      shapes.push({ type, i, y, color: j, text: z });
    } else if (index(i) && index(j) && price(y) && price(z) && color(c) &&
      (type === 'zone' || (type === 'line' && Number.isFinite(width) && width >= 0.5 && width <= 6))) {
      shapes.push({ type, i, y, j, z, color: c, width: type === 'line' ? width : 0 });
    } else throw Error('Invalid drawing command ' + (k + 1) + '. Check indices, prices, hex colors and labels.');
  }
  return { colors, shapes };
}

export function drawShapes(ctx: CanvasRenderingContext2D, shapes: Shape[], bars: readonly PriceBar[],
  x: (time: number) => number, y: (price: number) => number, spacing: number, bg: string) {
  ctx.save();
  ctx.font = 'bold 11px ui-monospace, monospace';
  for (const shape of shapes) {
    const a = x(bars[shape.i].time), b = y(shape.y);
    if (!Number.isFinite(a) || !Number.isFinite(b)) continue;
    ctx.fillStyle = ctx.strokeStyle = shape.color;
    if (shape.type === 'mark') {
      ctx.beginPath();
      ctx.arc(a, b, 3.5, 0, Math.PI * 2);
      ctx.fill();
      if (shape.text) {
        ctx.strokeStyle = bg;
        ctx.lineWidth = 3;
        ctx.strokeText(shape.text, a + 5, b - 4);
        ctx.fillText(shape.text, a + 5, b - 4);
      }
      continue;
    }
    const c = x(bars[shape.j].time), d = y(shape.z);
    if (shape.type === 'zone') {
      ctx.globalAlpha = 0.17;
      ctx.fillRect(Math.min(a,c) - spacing / 2, b, Math.abs(c-a) + spacing, d-b);
      ctx.globalAlpha = 1;
    } else {
      ctx.lineWidth = shape.width;
      ctx.beginPath();
      ctx.moveTo(a,b);
      ctx.lineTo(c,d);
      ctx.stroke();
    }
  }
  ctx.restore();
}
