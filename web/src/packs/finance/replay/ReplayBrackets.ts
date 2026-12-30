/**
 * The replayed trades as the chart draws them: a marker per fill, the open
 * position's cost as a price line, and the closed round trips' segments. The
 * chart has one markers plugin of its own, so the markers are a store it
 * subscribes to; the rest goes straight on the series.
 */

import { LineStyle, type IPriceLine, type ISeriesApi, type SeriesMarker, type Time } from 'lightweight-charts';
import {
  closedCountAt, fillCountAt, fillMarkers, openBracketAt, shownMarkers,
  type ClosedBracket, type OpenBracket, type ReplayFill, type ReplayModel,
} from './replayModel';
import { ReplaySegmentsPrimitive, type ReplaySegment } from './ReplaySegmentsPrimitive';

export interface ReplayColors {
  up: string;
  down: string;
  /** A trade whose return the account does not know. */
  neutral: string;
}

/** The words drawn on the chart. */
export interface ReplayLabels {
  fill(fill: ReplayFill): string;
  open(open: OpenBracket): string;
  closed(trip: ClosedBracket): string;
}

export interface ReplayLook {
  colors: ReplayColors;
  labels: ReplayLabels;
  /** The chart has room for the newest fills' labels alone (`shownMarkers`). */
  narrow: boolean;
}

/** Every fill marker and closed-trip segment of a model, built once; a frame shows a prefix. */
interface ModelMarks {
  model: ReplayModel;
  markers: SeriesMarker<Time>[];
  segments: ReplaySegment[];
}

const EMPTY_MARKERS: SeriesMarker<Time>[] = [];

export class ReplayBrackets {
  private look: ReplayLook = {
    colors: { up: '#3FB950', down: '#F85149', neutral: '#9B9FA6' },
    labels: {
      fill: (f) => `${f.side > 0 ? '+' : '-'}${f.qty}`,
      open: (o) => `${o.side > 0 ? 'L' : 'S'} ${o.qty}`,
      closed: (c) => (c.ret == null ? '' : `${(c.ret * 100).toFixed(1)}%`),
    },
    narrow: false,
  };
  private marks: ModelMarks | null = null;
  private markers: SeriesMarker<Time>[] = EMPTY_MARKERS;
  private readonly listeners = new Set<() => void>();

  private priceLine: IPriceLine | null = null;
  private segments: ReplaySegmentsPrimitive | null = null;
  private segmentsOn: ISeriesApi<'Candlestick'> | null = null;
  /** What is on the chart, null for nothing in this look: a frame that brings in no trade draws none again. */
  private drawn: { model: ReplayModel; fills: number; closed: number } | null = null;

  constructor(private readonly series: () => ISeriesApi<'Candlestick'> | null) {}

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getMarkers = (): SeriesMarker<Time>[] => this.markers;

  /** Takes effect at the next `draw`. */
  setLook(look: ReplayLook): void {
    this.look = look;
    this.marks = null;
    this.drawn = null;
  }

  /** The trades in by bar `idx`; nothing without a model or before its first bar. */
  draw(model: ReplayModel | null, idx: number): void {
    if (!model || idx < 0) {
      this.clear();
      return;
    }
    const marks = this.marksFor(model);
    const drawn = this.drawn?.model === model ? this.drawn : null;
    const fills = fillCountAt(model, idx);
    if (drawn?.fills !== fills) this.setMarkers(shownMarkers(model, marks.markers, fills, this.look.narrow));
    const closed = closedCountAt(model, idx);
    const series = this.series();
    if (!series) {
      this.drawn = { model, fills, closed: -1 };
      return;
    }
    if (drawn?.closed !== closed) {
      if (this.segmentsOn !== series) {
        this.detachSegments();
        this.segments = new ReplaySegmentsPrimitive();
        series.attachPrimitive(this.segments);
        this.segmentsOn = series;
      }
      this.segments?.setSegments(marks.segments.slice(0, closed));
    }
    this.drawn = { model, fills, closed };
    const open = openBracketAt(model, idx);
    if (!open) {
      this.removePriceLine();
      return;
    }
    const options = {
      price: open.price,
      color: this.toneOf(open.ret),
      lineWidth: 1 as const,
      lineStyle: LineStyle.Dashed,
      axisLabelVisible: true,
      title: this.look.labels.open(open),
    };
    if (this.priceLine) this.priceLine.applyOptions(options);
    else this.priceLine = series.createPriceLine(options);
  }

  clear(): void {
    this.removePriceLine();
    this.detachSegments();
    this.drawn = null;
    if (this.markers !== EMPTY_MARKERS) this.setMarkers(EMPTY_MARKERS);
  }

  /** The chart is going away: let go of its objects. */
  dispose(): void {
    this.priceLine = null;
    this.segments = null;
    this.segmentsOn = null;
  }

  private setMarkers(markers: SeriesMarker<Time>[]): void {
    this.markers = markers;
    for (const listener of this.listeners) listener();
  }

  /** The model's markers and segments, built once per model and look. */
  private marksFor(model: ReplayModel): ModelMarks {
    if (this.marks?.model === model) return this.marks;
    const { colors, labels } = this.look;
    const markers = fillMarkers(model, { up: colors.up, down: colors.down, label: labels.fill });
    const segments = model.closed.map((trip): ReplaySegment => ({
      from: { time: model.tape[trip.entryBar].time, price: trip.entryPrice },
      to: { time: model.tape[trip.exitBar].time, price: trip.exitPrice },
      color: this.toneOf(trip.ret),
      label: labels.closed(trip),
    }));
    return (this.marks = { model, markers, segments });
  }

  private toneOf(ret: number | null): string {
    const { up, down, neutral } = this.look.colors;
    return ret == null ? neutral : ret >= 0 ? up : down;
  }

  private removePriceLine(): void {
    if (!this.priceLine) return;
    try {
      this.series()?.removePriceLine(this.priceLine);
    } catch {
      /* the series went with the chart */
    }
    this.priceLine = null;
  }

  private detachSegments(): void {
    if (this.segments && this.segmentsOn) {
      try {
        this.segmentsOn.detachPrimitive(this.segments);
      } catch {
        /* disposed */
      }
    }
    this.segments = null;
    this.segmentsOn = null;
  }
}
