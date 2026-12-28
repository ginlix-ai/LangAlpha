import { roundRectPath } from '@/pages/MarketView/utils/canvasKit';
import type { TimelineMarks } from './replayModel';
import type { TimelineScale } from './timelineScale';

export interface TimelineColors {
  /** The line through a gap between accounts. */
  track: string;
  playhead: string;
  up: string;
  down: string;
  drawdown: string;
  /** An account's stretch of the strip. */
  band: string;
  /** A muted one's (`TimelineBand.muted`), and that of a feed's only account. */
  bandMuted: string;
}

/** The strip's margin at either end, so the playhead and a mark on the first or last bar show whole. */
export const STRIP_PAD = 6;
const TRACK_TOP = 10;
const TRACK_H = 14;
const RADIUS = 3;
/** Between two accounts that follow each other without a gap. */
const SEAM = 2;
const TICK_W = 2;
const TICK_H = 4;
/** One mark at most in this many pixels, a side: more would run together into a line. */
const TICK_SLOT = 4;
/** How strong what is past the playhead shows, and another symbol's fill. */
const AHEAD = 0.45;
const OTHERS = 0.2;

const across = (scale: TimelineScale, w: number) => {
  const x = (share: number) => STRIP_PAD + share * (w - 2 * STRIP_PAD);
  return { x, at: (bar: number) => x(scale.at(bar)) };
};

/**
 * The strip but for the playhead, in full strength: a rounded stretch per
 * account with its drawdown hanging from the top, a thin line where there is
 * no account, and a mark per fill, sells above and buys below, those of the
 * chart's symbol over the rest. All accounts' drawdowns are on one scale.
 */
export function paintStrip(
  ctx: CanvasRenderingContext2D,
  { w, scale, lo, hi, marks, colors }: { w: number; scale: TimelineScale; lo: number; hi: number; marks: TimelineMarks | null; colors: TimelineColors },
): void {
  const { x, at } = across(scale, w);
  const accounts = (marks?.bands ?? [])
    .map((band, k) => ({ k, lo: band.lo, hi: band.hi, muted: band.muted, from: x(scale.bands[k].from), to: x(scale.bands[k].to) }))
    .filter((a) => a.hi >= lo && a.lo <= hi);
  if (!marks?.bands?.length) accounts.push({ k: 0, lo, hi, muted: true, from: x(0), to: x(1) });

  let worst = 0;
  for (const d of marks?.dd ?? []) worst = Math.min(worst, d);

  const gap = (from: number, to: number) => {
    if (to - from <= 2 * SEAM) return;
    ctx.fillStyle = colors.track;
    ctx.fillRect(from + SEAM, TRACK_TOP + TRACK_H / 2 - 0.5, to - from - 2 * SEAM, 1);
  };
  let end = x(0);
  accounts.forEach((a, i) => {
    gap(end, a.from);
    end = a.to;
    const to = i + 1 < accounts.length ? Math.min(a.to, accounts[i + 1].from - SEAM) : a.to;
    ctx.save();
    roundRectPath(ctx, a.from, TRACK_TOP, Math.max(2, to - a.from), TRACK_H, RADIUS);
    ctx.fillStyle = a.muted ? colors.bandMuted : colors.band;
    ctx.fill();
    if (marks && worst < 0) {
      // One shape, not a bar per row: bars closer than a pixel would lie over each other and darken.
      ctx.clip();
      ctx.beginPath();
      ctx.moveTo(a.from, TRACK_TOP);
      let depth = 0;
      for (let r = 0; r < marks.dd.length; r++) {
        const bar = marks.ddBar[r];
        // A row may show on the next account's first bar, and is none of its own.
        if (marks.ddStretch[r] !== a.k || bar < Math.max(lo, a.lo) || bar > Math.min(hi, a.hi)) continue;
        depth = (TRACK_H * marks.dd[r]) / worst;
        ctx.lineTo(at(bar), TRACK_TOP + depth);
      }
      // The last one known holds to the account's end, as its figures do.
      ctx.lineTo(a.to, TRACK_TOP + depth);
      ctx.lineTo(a.to, TRACK_TOP);
      ctx.fillStyle = colors.drawdown;
      ctx.fill();
    }
    ctx.restore();
  });
  gap(end, x(1));
  if (!marks) return;

  /** Per slot and side: 1 for another symbol's fill, 2 for the chart's. */
  const slots = [new Uint8Array(Math.ceil(w / TICK_SLOT) + 1), new Uint8Array(Math.ceil(w / TICK_SLOT) + 1)];
  for (let k = 0; k < marks.fillBar.length; k++) {
    const bar = marks.fillBar[k];
    if (bar < lo || bar > hi) continue;
    const side = slots[marks.fillSide[k] > 0 ? 1 : 0];
    const slot = Math.round((at(bar) - STRIP_PAD) / TICK_SLOT);
    side[slot] = Math.max(side[slot], marks.fillMine[k] ? 2 : 1);
  }
  slots.forEach((side, buys) => {
    ctx.fillStyle = buys ? colors.up : colors.down;
    side.forEach((kind, slot) => {
      if (!kind) return;
      ctx.globalAlpha = kind === 2 ? 1 : OTHERS;
      ctx.fillRect(STRIP_PAD + slot * TICK_SLOT - TICK_W / 2, buys ? TRACK_TOP + TRACK_H + 2 : TRACK_TOP - 2 - TICK_H, TICK_W, TICK_H);
    });
  });
  ctx.globalAlpha = 1;
}

/** The strip `back` (`paintStrip`) on `ctx`, faint past the playhead, and the playhead on bar `idx`. */
export function paintPlayhead(
  ctx: CanvasRenderingContext2D, back: HTMLCanvasElement,
  { w, dpr, scale, idx, colors }: { w: number; dpr: number; scale: TimelineScale; idx: number; colors: TimelineColors },
): void {
  const px = across(scale, w).at(idx);
  const { width, height } = back;
  const cut = Math.round(px * dpr);
  ctx.setTransform(1, 0, 0, 1, 0, 0);
  ctx.clearRect(0, 0, width, height);
  ctx.drawImage(back, 0, 0, cut, height, 0, 0, cut, height);
  ctx.globalAlpha = AHEAD;
  ctx.drawImage(back, cut, 0, width - cut, height, cut, 0, width - cut, height);
  ctx.globalAlpha = 1;
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  // Room around it, so it stands off the marks it is over.
  ctx.clearRect(px - 3, TRACK_TOP - 6, 6, TRACK_H + 12);
  roundRectPath(ctx, px - 1.5, TRACK_TOP - 5, 3, TRACK_H + 10, 1.5);
  ctx.fillStyle = colors.playhead;
  ctx.fill();
}
