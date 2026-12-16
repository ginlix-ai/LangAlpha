import * as z from 'zod/mini';

const MIN_CHART = 144;
const sizes = z.array(z.number().check(z.gte(MIN_CHART), z.lte(100000)));
const sum = (values: number[]) => values.reduce((a, b) => a + b, 0);
const pixels = (values: number[]) => values.map(h => h + 'px').join(' ');

export function rowGeometry(charts: number[], panels: number[], panelMin: number, gap: number) {
  const defaults = [...charts, ...panels.map(h => Math.max(h, panelMin))];
  if (!charts.length || defaults.length < 2 || !defaults.every(h => h >= MIN_CHART)) return;
  const min = [...charts.map(() => MIN_CHART), ...panels.map(() => panelMin)];
  return { charts: charts.length, defaults, min, gap };
}

export type RowGeometry = NonNullable<ReturnType<typeof rowGeometry>>;

export function parseHeights(saved: string | null, count: number) {
  if (!saved) return;
  const result = sizes.safeParse(saved.split(',').map(Number));
  if (result.success && result.data.length === count) return result.data;
}

// Scale the space above the minimums so a shorter window keeps every row usable.
export function fitRows({ min, defaults }: RowGeometry, saved?: number[]) {
  if (!saved) return;
  const extra = saved.map((h, i) => Math.max(0, h - min[i]));
  const available = sum(extra);
  if (!available) return;
  const scale = (sum(defaults) - sum(min)) / available;
  return extra.map((h, i) => min[i] + h * scale);
}

export function moveDivider(heights: number[], min: number[], i: number, delta: number) {
  const move = Math.max(min[i] - heights[i], Math.min(delta, heights[i + 1] - min[i + 1]));
  if (!move) return heights;
  const next = [...heights];
  next[i] += move;
  next[i + 1] -= move;
  return next;
}

export function rowTemplates({ charts, gap }: RowGeometry, heights: number[]) {
  const inner = heights.slice(0, charts);
  const parent = sum(inner) + gap * (charts - 1);
  return { inner: pixels(inner), outer: charts < heights.length ? pixels([parent, ...heights.slice(charts)]) : undefined };
}
