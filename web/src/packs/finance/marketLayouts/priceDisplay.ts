import { paintStudy } from './rangePaint';
import type { RangeStudy, sessions } from './rangeStudies';
import { drawShapes, type Drawing } from './drawings';
import type { IChartApiBase, IPrimitivePaneView, Time, UTCTimestamp } from 'lightweight-charts';
import { candleStyle, type ChartThemeColors } from '@/pages/MarketView/utils/chartConstants';
import type { Pane, PriceStyle } from './model.mjs';
import type { CandleProfiles } from './candleProfiles';

// Resolve once for drawing, framing and chat. Keep the preference intact
// so switching back to a coarser interval restores the profile.
export function displayStyle(style: Pane, interval: string): Pane;
export function displayStyle(style: PriceStyle, interval: string): PriceStyle;
export function displayStyle(style: PriceStyle, interval: string): PriceStyle {
  if (interval === '1day' && style.profileRange === 'previous') return { ...style, profileRange: 'visible' };
  const resolved = interval === '1min' && style.candle === 'volume-profile' ? { ...style, candle: 'standard' as const } : style;
  return interval !== '1day' && !style.profileRange && style.volumeOverlays?.includes('profile')
    ? { ...resolved, profileRange: 'visible' } : resolved;
}

export interface PriceBar {
  time: number;
  tradeDay?: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume?: number | null;
}

export function pricePaint(colors: ChartThemeColors, style: PriceStyle) {
  if (!style.candle || style.candle === 'standard') return candleStyle(colors);
  // Keep the raw price series on the scale for annotations, the last quote,
  // and crosshair readouts. The primitive paints the alternate glyphs.
  return { upColor: 'transparent', downColor: 'transparent', wickUpColor: 'transparent',
    wickDownColor: 'transparent', borderVisible: false };
}

function volume(bar: PriceBar) {
  return bar.volume && Number.isFinite(bar.volume) && bar.volume > 0 ? bar.volume : 0;
}

// Same overlap weights as chartkit.analysis.volume_profile. OHLCV cannot
// tell us where within a bar the trades actually took place.
export function visibleProfile(bars: readonly PriceBar[], bins = 36) {
  let low = Infinity, high = -Infinity;
  for (const bar of bars) {
    if (!volume(bar)) continue;
    low = Math.min(low, bar.low);
    high = Math.max(high, bar.high);
  }
  if (!Number.isFinite(low)) return null;
  const step = (high - low) / bins;
  const rows = new Float64Array(step ? bins : 1);
  const index = (p: number) => step ? Math.min(bins - 1, Math.floor((p - low) / step)) : 0;
  for (const bar of bars) {
    const v = volume(bar);
    if (!v) continue;
    const a = index(bar.low), b = index(bar.high);
    if (a === b) rows[a] += v;
    else for (let j = a; j <= b; j++) {
      const overlap = Math.min(bar.high, low + (j + 1) * step) - Math.max(bar.low, low + j * step);
      rows[j] += v * Math.max(0, overlap) / (bar.high - bar.low);
    }
  }
  const peak = rows.indexOf(Math.max(...rows));
  // Grow a contiguous value area from the busiest price toward the
  // heavier adjacent band. Include the whole band that crosses 70%.
  let first = peak, last = peak, sum = rows[peak];
  const target = rows.reduce((a, b) => a + b, 0) * 0.7;
  while (sum < target && (first > 0 || last < rows.length - 1)) {
    sum += (rows[first - 1] ?? -1) >= (rows[last + 1] ?? -1) ? rows[--first] : rows[++last];
  }
  return { rows, low, step, peak, first, last, price: low + (peak + 0.5) * step };
}

export function heikinAshi(bars: readonly PriceBar[], from = 0, to = bars.length) {
  const result: PriceBar[] = [];
  // The seed's weight halves each session. Warm up beyond double precision
  // so scrolling doesn't re-seed the first visible bar at its raw open.
  let previous: PriceBar | undefined;
  for (let i = Math.max(0, from - 60); i < to; i++) {
    const b = bars[i];
    const open: number = previous ? (previous.open + previous.close) / 2 : (b.open + b.close) / 2;
    previous = { ...b, open, high: Math.max(b.high, open), low: Math.min(b.low, open),
      close: (b.open + b.high + b.low + b.close) / 4 };
    if (i >= from) result.push(previous);
  }
  return result;
}

/** The first of `bars[0..end)` at or after `time`; `end` when none is. */
function lowerBound(bars: readonly PriceBar[], time: number, end = bars.length) {
  let lo = 0, hi = end;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (bars[mid].time < time) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

interface Attached {
  chart: IChartApiBase<Time>;
  series: { priceToCoordinate: (price: number) => number | null };
  requestUpdate: () => void;
}

export class PriceDisplay {
  private host?: Attached;
  private profiles?: CandleProfiles;

  setProfiles(profiles?: CandleProfiles) {
    this.profiles = profiles;
    this.host?.requestUpdate();
  }

  private options?: {
    /**
     * The bars on the series, `bars[0..end)`: a bar replay steps along its
     * tape rather than cutting it every bar, so a paint reads the window it
     * is given rather than a copy.
     */
    bars: () => { bars: readonly PriceBar[]; end: number };
    style: PriceStyle;
    colors: ChartThemeColors;
    opacity?: (time: number) => number;
    drawing?: Drawing;
    study?: RangeStudy;
    sessions?: ReturnType<typeof sessions>;
  };

  attached(host: Attached) { this.host = host; }
  detached() { this.host = undefined; }
  configure(options: PriceDisplay['options']) {
    this.options = options;
    this.host?.requestUpdate();
  }

  private prior(bars: readonly PriceBar[], to: number) {
    const days = this.options?.sessions;
    if (!days) return;
    const day = days.findLast(d => d.next <= to - 1);
    return day ? day.indices.map(i => bars[i]) : [];
  }

  // After a gap the first smoothed open can sit outside the raw range.
  // Every subsequent open lies between it and a visible price.
  autoscaleInfo() {
    if (!this.options || (!this.options.sessions && !this.options.study && this.options.style.candle !== 'heikin-ashi')) return null;
    const range = this.host?.chart.timeScale().getVisibleRange();
    if (!range) return null;
    const { bars, end: shown } = this.options.bars();
    const start = lowerBound(bars, Number(range.from), shown);
    if (start >= shown || bars[start].time > Number(range.to)) return null;
    const end = lowerBound(bars, Number(range.to) + 1, shown);
    const levels: number[] = [];
    if (this.options.style.candle === 'heikin-ashi') {
      const [first] = heikinAshi(bars, start, start + 1);
      levels.push(first.low, first.high);
    }
    for (const b of this.prior(bars, end) ?? []) levels.push(b.low, b.high);
    const study = this.options.study;
    if (study) for (let i = start; i < end; i++) {
      const p = study.points.get(bars[i].time);
      if (p?.low != null && p.high != null) levels.push(p.low, p.high);
      if (p && 'vwap' in p && p.vwap != null) levels.push(p.vwap);
      if (p && 'previous' in p && p.previous) levels.push(p.previous.low, p.previous.high, p.previous.close);
    }
    return levels.length ? { priceRange: { minValue: Math.min(...levels), maxValue: Math.max(...levels) } } : null;
  }

  paneViews(): IPrimitivePaneView[] {
    const opt = this.options;
    if (!opt) return [];
    const views: IPrimitivePaneView[] = [];
    if (opt.study || (opt.style.candle && opt.style.candle !== 'standard') || opt.style.volumeOverlays?.some(t => t !== 'session')) {
      views.push({ zOrder: () => 'bottom', renderer: () => ({
        draw: target => target.useMediaCoordinateSpace(({ context, mediaSize }) => {
          this.paint(context, mediaSize.width, mediaSize.height);
        }),
      }) });
    }
    const shapes = opt.drawing?.shapes;
    if (shapes?.length) views.push({ zOrder: () => 'top', renderer: () => ({
      draw: target => target.useMediaCoordinateSpace(({ context }) => {
        if (!this.host) return;
        const { chart, series } = this.host;
        const ts = chart.timeScale();
        drawShapes(context, shapes, opt.bars().bars, time => ts.timeToCoordinate(time as UTCTimestamp) ?? NaN,
          price => series.priceToCoordinate(price) ?? NaN, ts.options().barSpacing, opt.colors.bg);
      }),
    }) });
    return views;
  }

  private paint(ctx: CanvasRenderingContext2D, width: number, height: number) {
    if (!this.host || !this.options) return;
    const { chart, series } = this.host;
    const { colors, style, opacity } = this.options;
    const ts = chart.timeScale(), range = ts.getVisibleRange();
    if (!range) return;
    const { bars, end } = this.options.bars();
    const from = lowerBound(bars, Number(range.from), end);
    const to = lowerBound(bars, Number(range.to) + 1, end);
    if (to <= from) return;
    const raw = bars.slice(from, to);
    const y = (price: number) => series.priceToCoordinate(price) ?? NaN;
    const overlays = style.volumeOverlays ?? [];
    ctx.save();
    if (this.options.study) paintStudy(ctx, this.options.study, raw,
      time => ts.timeToCoordinate(time as UTCTimestamp) ?? NaN, y, ts.options().barSpacing,
      overlays.includes('session') ? height * 0.8 : height, colors);
    if (overlays.includes('profile')) {
      const p = visibleProfile(this.prior(bars, to) ?? raw, style.profileRange ? 48 : Math.max(12, Math.min(48, Math.floor(height / 9))));
      if (p) {
        const maxWidth = Math.min(185, width * 0.23);
        for (const [i, amount] of p.rows.entries()) {
          const a = y(p.low + i * p.step), b = y(p.low + (i + 1) * p.step);
          const w = maxWidth * amount / p.rows[p.peak];
          ctx.fillStyle = i === p.peak ? colors.rsiLine : colors.profileBand;
          ctx.globalAlpha = i === p.peak ? 0.68 : 0.28;
          if (style.profileRange && i !== p.peak) ctx.globalAlpha = i >= p.first && i <= p.last ? 0.55 : 0.18;
          ctx.fillRect(width - w, b, w, Math.max(p.step ? 1 : 3, a - b - 1));
        }
        const center = y(p.price);
        if (style.profileRange && p.step) {
          ctx.save();
          ctx.globalAlpha = 1;
          ctx.fillStyle = ctx.strokeStyle = colors.profileBand;
          ctx.font = 'bold 11px ui-monospace, monospace';
          ctx.setLineDash([4, 4]);
          for (const edge of [p.first, p.last + 1]) {
            const price = p.low + edge * p.step;
            const level = y(price);
            ctx.beginPath();
            ctx.moveTo(0, level);
            ctx.lineTo(width, level);
            ctx.stroke();
            if (Math.abs(level - center) > 18) {
              const label = (edge === p.first ? 'VAL ' : 'VAH ') + Number(price.toPrecision(5));
              ctx.fillStyle = colors.bg;
              ctx.fillRect(width - 88, level - 8, 88, 16);
              ctx.fillStyle = colors.profileBand;
              ctx.fillText(label, width - 84, level + 4);
            }
          }
          ctx.restore();
        }
        ctx.globalAlpha = 0.82;
        ctx.fillStyle = colors.rsiLine;
        ctx.fillRect(0, center, width, 1);
        ctx.font = style.profileRange ? 'bold 11px ui-monospace, monospace' : '10px ui-monospace, monospace';
        const text = 'POC ≈ ' + Number(p.price.toPrecision(5));
        const size = ctx.measureText(text).width + 8;
        ctx.fillStyle = colors.bg;
        ctx.fillRect(width - size, center - 8, size, 16);
        ctx.fillStyle = colors.rsiLine;
        ctx.globalAlpha = 1;
        ctx.fillText(text, width - size + 4, center + 3);
      }
    }
    const kind = style.candle ?? 'standard';
    const points = kind === 'heikin-ashi' ? heikinAshi(bars, from, to) : raw;
    const spacing = ts.options().barSpacing;
    const body = Math.max(1, Math.round(spacing * 0.74));
    const peak = overlays.includes('bubbles') ? raw.reduce((m, bar) => Math.max(m, volume(bar)), 0) : 0;
    for (let i = 0; i < points.length; i++) {
      const bar = points[i];
      const coord = ts.timeToCoordinate(bar.time as UTCTimestamp);
      if (coord == null) continue;
      const x = Math.round(coord) + 0.5, alpha = opacity?.(bar.time) ?? 1;
      if (peak && volume(raw[i])) {
        const radius = Math.min(18, spacing * 0.82) * Math.sqrt(volume(raw[i]) / peak);
        ctx.fillStyle = ctx.strokeStyle = raw[i].close >= raw[i].open ? colors.upColor : colors.downColor;
        ctx.beginPath();
        ctx.arc(x, y(raw[i].close), radius, 0, Math.PI * 2);
        ctx.globalAlpha = alpha * 0.16;
        ctx.fill();
        ctx.globalAlpha = alpha * 0.58;
        ctx.stroke();
      }
      if (kind === 'standard') continue;
      const prior = bars[from + i - 1];
      const up = bar.close >= (kind === 'hollow' && prior ? prior.close : bar.open);
      ctx.globalAlpha = alpha;
      ctx.strokeStyle = ctx.fillStyle = this.options.drawing?.colors.get(from + i) ?? (up ? colors.upColor : colors.downColor);
      const open = y(bar.open), close = y(bar.close);
      const top = Math.min(open, close), bottom = Math.max(open, close);
      const left = x - Math.floor(body / 2);
      ctx.beginPath();
      ctx.moveTo(x, y(bar.high));
      if (kind === 'ohlc') {
        ctx.lineTo(x, y(bar.low));
        ctx.moveTo(left, open); ctx.lineTo(x, open);
        ctx.moveTo(x, close); ctx.lineTo(x + body / 2, close);
      } else {
        ctx.lineTo(x, top);
        ctx.moveTo(x, bottom); ctx.lineTo(x, y(bar.low));
        if ((kind === 'volume-profile' || (kind === 'hollow' && bar.close > bar.open)) && body > 2) {
          ctx.rect(left, top, body - 1, Math.max(1, bottom - top));
        } else ctx.fillRect(left - 0.5, top, body, Math.max(1, bottom - top));
      }
      ctx.stroke();
      const p = kind === 'volume-profile' && body > 3 && this.profiles?.get(bar.time);
      if (p) {
        const rowY = (i: number) => y(p.low + i * p.step);
        const start = left + 1, span = body - 3;
        ctx.fillStyle = colors.text;
        ctx.globalAlpha = alpha * 0.14;
        ctx.fillRect(start, rowY(p.last + 1), span, rowY(p.first) - rowY(p.last + 1));
        ctx.globalAlpha = alpha * 0.92;
        for (let k = 0; k < p.rows.length; k++) {
          if (!p.rows[k]) continue;
          ctx.fillStyle = k >= p.first && k <= p.last ? colors.text : colors.profileBand;
          const y0 = rowY(k + 1), h = rowY(k) - y0;
          ctx.fillRect(start, y0, span * p.rows[k] / p.rows[p.peak], Math.max(1, h - (h > 3 ? 0.5 : 0)));
        }
        ctx.fillStyle = colors.profilePeak;
        ctx.fillRect(start, Math.round(y(p.price)), span, 1.5);
      }
    }
    ctx.restore();
  }
}
