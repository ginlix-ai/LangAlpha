/**
 * The closed round trips of a replay, drawn on the price pane: a line from
 * each entry to its exit, a dot at both ends and the trip's return and length
 * beside its middle. One primitive for all of them, so a run with hundreds of
 * trades adds one object to the chart rather than a series per trade.
 */

import type {
  IChartApiBase,
  IPrimitivePaneRenderer,
  IPrimitivePaneView,
  ISeriesApi,
  PrimitivePaneViewZOrder,
  SeriesType,
  Time,
} from 'lightweight-charts';
import type { CanvasRenderingTarget2D } from 'fancy-canvas';

export interface ReplaySegment {
  from: { time: number; price: number };
  to: { time: number; price: number };
  color: string;
  label: string;
}

interface Attached {
  chart: IChartApiBase<Time>;
  series: ISeriesApi<SeriesType, Time>;
  requestUpdate: () => void;
}

export class ReplaySegmentsPrimitive {
  private segments: readonly ReplaySegment[] = [];
  private host: Attached | null = null;
  private font = '11px sans-serif';

  attached(host: Attached): void {
    this.host = host;
    this.font = `11px ${getComputedStyle(host.chart.chartElement()).fontFamily || 'sans-serif'}`;
  }

  detached(): void {
    this.host = null;
  }

  setSegments(segments: readonly ReplaySegment[]): void {
    this.segments = segments;
    this.host?.requestUpdate();
  }

  updateAllViews(): void {}

  paneViews(): IPrimitivePaneView[] {
    const source = this;
    return [{
      zOrder(): PrimitivePaneViewZOrder { return 'top'; },
      renderer(): IPrimitivePaneRenderer {
        return {
          draw(target: CanvasRenderingTarget2D): void {
            const host = source.host;
            if (!host || !source.segments.length) return;
            const scale = host.chart.timeScale();
            const visible = scale.getVisibleRange();
            if (!visible) return;
            const left = Number(visible.from);
            const right = Number(visible.to);
            target.useMediaCoordinateSpace(({ context: ctx }) => {
              ctx.font = source.font;
              ctx.textBaseline = 'middle';
              for (const s of source.segments) {
                if (s.to.time < left || s.from.time > right) continue;
                const x1 = scale.timeToCoordinate(s.from.time as Time);
                const x2 = scale.timeToCoordinate(s.to.time as Time);
                const y1 = host.series.priceToCoordinate(s.from.price);
                const y2 = host.series.priceToCoordinate(s.to.price);
                if (x1 == null || x2 == null || y1 == null || y2 == null) continue;
                ctx.strokeStyle = s.color;
                ctx.fillStyle = s.color;
                ctx.lineWidth = 2;
                ctx.globalAlpha = 0.75;
                ctx.beginPath();
                ctx.moveTo(x1, y1);
                ctx.lineTo(x2, y2);
                ctx.stroke();
                ctx.globalAlpha = 1;
                for (const [x, y] of [[x1, y1], [x2, y2]]) {
                  ctx.beginPath();
                  ctx.arc(x, y, 3, 0, Math.PI * 2);
                  ctx.fill();
                }
                // At the middle of the line, clear of the fill markers at its
                // ends: above a trip that rose, below one that fell.
                const up = y2 <= y1;
                ctx.textAlign = 'center';
                ctx.fillText(s.label, (x1 + x2) / 2, (y1 + y2) / 2 + (up ? -12 : 12));
              }
            });
          },
        };
      },
    }];
  }
}
