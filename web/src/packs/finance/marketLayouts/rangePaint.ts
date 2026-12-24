import type { ChartThemeColors } from '@/pages/MarketView/utils/chartConstants';
import type { PriceBar } from './priceDisplay';
import type { RangeStudy } from './rangeStudies';

export function paintStudy(ctx: CanvasRenderingContext2D, study: RangeStudy, bars: readonly PriceBar[],
  x: (time: number) => number, y: (price: number) => number, spacing: number, height: number, colors: ChartThemeColors) {
  const blue = colors.profileBand;
  ctx.save();
  if (study.kind === 'opening-range') {
    let last;
    for (const bar of bars) {
      const p = study.points.get(bar.time);
      if (!p) continue;
      const center = x(bar.time), left = center - spacing / 2;
      if (p.previous) {
        ctx.globalAlpha = 0.54;
        ctx.fillStyle = colors.text;
        for (const level of Object.values(p.previous)) ctx.fillRect(left, y(level), spacing * 0.65, 1);
      }
      if (p.high != null && p.low != null) {
        ctx.fillStyle = blue;
        ctx.globalAlpha = 0.1;
        ctx.fillRect(left, y(p.high), spacing, y(p.low) - y(p.high));
        ctx.globalAlpha = 0.9;
        for (const level of [p.high, p.low]) ctx.fillRect(left, y(level), spacing + 0.5, 1.4);
      }
      if (p.vwap != null && last?.start === p.start && last.vwap != null) {
        ctx.globalAlpha = 1;
        ctx.strokeStyle = colors.rsiLine;
        ctx.lineWidth = 1.7;
        ctx.beginPath();
        ctx.moveTo(last.x, y(last.vwap));
        ctx.lineTo(center, y(p.vwap));
        ctx.stroke();
      }
      last = { ...p, x: center };
    }
  } else {
    const data = bars.flatMap(bar => {
      const point = study.points.get(bar.time);
      return point ? [{ ...point, x: x(bar.time) }] : [];
    });
    const max = Math.max(...data.map(p => Math.abs(p.momentum ?? 0)), 0);
    const zero = height * 0.89;
    ctx.fillStyle = colors.grid;
    ctx.fillRect(0, zero, ctx.canvas.width, 1);
    for (const p of data) {
      if (p.release) {
        ctx.globalAlpha = 0.12;
        ctx.fillStyle = colors.rsiLine;
        ctx.fillRect(p.x - spacing / 2, 0, spacing, zero);
      }
      if (p.compressed) {
        ctx.fillStyle = blue;
        ctx.globalAlpha = 0.14;
        ctx.fillRect(p.x - spacing / 2, y(p.high), spacing, y(p.low) - y(p.high));
      }
      if (p.momentum != null && max) {
        ctx.fillStyle = p.momentum >= 0 ? colors.upColor : colors.downColor;
        ctx.globalAlpha = 0.76;
        ctx.fillRect(p.x - spacing * 0.38, zero, spacing * 0.76, -height * 0.086 * p.momentum / max);
      }
      if (p.compressed || p.release) {
        ctx.globalAlpha = 1;
        ctx.fillStyle = p.release ? colors.rsiLine : blue;
        ctx.beginPath();
        ctx.arc(p.x, zero, p.release ? 4 : Math.min(2.5, spacing / 3), 0, 2 * Math.PI);
        ctx.fill();
      }
    }
    ctx.globalAlpha = 0.85;
    ctx.strokeStyle = blue;
    for (const side of ['high', 'low'] as const) {
      ctx.beginPath();
      for (const p of data) ctx.lineTo(p.x, y(p[side]));
      ctx.stroke();
    }
  }
  ctx.restore();
}
