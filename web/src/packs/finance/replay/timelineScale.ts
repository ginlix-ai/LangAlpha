import type { TimelineBand } from './replayModel';

/** The least share of the strip a stretch gets, and the most of it the least shares take together, where there are too many for that. */
const LEAST = 0.2;
const LEAST_IN_ALL = 0.8;

/** Where bars stand on the timeline strip, as shares of its width, and back. */
export interface TimelineScale {
  at: (bar: number) => number;
  barAt: (share: number) => number;
  /** Each band's ends on the strip. */
  bands: { from: number; to: number }[];
}

/**
 * The strip's scale from bar `lo` to `hi`. One account's bars are spread
 * evenly. Of several, each stretch gets at least `LEAST` of the strip, taken
 * from the longer ones: an account a few days old beside years of another
 * would else be too thin to see or to pick a day from. Within a stretch, and
 * within a gap, bars are still spread evenly.
 */
export function timelineScale(lo: number, hi: number, bands: readonly TimelineBand[] = []): TimelineScale {
  const span = Math.max(1, hi - lo);
  const clip = (bar: number) => Math.max(lo, Math.min(hi, bar));
  const least = Math.min(LEAST, LEAST_IN_ALL / Math.max(1, bands.length));

  /** Stretches and the runs of bars between them, in order; `band` is -1 for the latter. */
  const runs: { from: number; to: number; band: number; share: number }[] = [];
  let next = lo;
  // A window of one bar has no length to go by, so its stretches share it evenly.
  const add = (from: number, to: number, band: number) => runs.push({ from, to, band, share: hi > lo ? (to - from) / span : band < 0 ? 0 : 1 });
  bands.forEach((b, k) => {
    const from = Math.max(next, clip(b.lo));
    const to = Math.max(from, clip(b.hi));
    if (from > next) add(next, from, -1);
    add(from, to, k);
    next = to;
  });
  if (hi > next || !runs.length) add(next, Math.max(next, hi), -1);

  // What the thin stretches are short of comes off the others, by what each has over its own least.
  const floor = (r: { band: number }) => (r.band >= 0 ? least : 0);
  const short = runs.reduce((n, r) => n + Math.max(0, floor(r) - r.share), 0);
  const spare = runs.reduce((n, r) => n + Math.max(0, r.share - floor(r)), 0);
  if (short > 0 && spare > 0) {
    for (const r of runs) r.share = Math.max(floor(r), r.share - (Math.max(0, r.share - floor(r)) * short) / spare);
  }
  const total = runs.reduce((n, r) => n + r.share, 0) || 1;
  let end = 0;
  const laid = runs.map((r) => {
    const start = end;
    end += r.share / total;
    return { ...r, start, end };
  });

  return {
    at: (bar) => {
      const b = clip(bar);
      const r = laid.findLast((run) => run.from <= b) ?? laid[0];
      return r.to > r.from ? r.start + ((b - r.from) / (r.to - r.from)) * (r.end - r.start) : r.end;
    },
    barAt: (share) => {
      const s = Math.max(0, Math.min(1, share));
      const r = laid.find((run) => s <= run.end) ?? laid[laid.length - 1];
      return r.end > r.start ? r.from + ((s - r.start) / (r.end - r.start)) * (r.to - r.from) : r.to;
    },
    bands: laid.filter((r) => r.band >= 0).map((r) => ({ from: r.start, to: r.end })),
  };
}
