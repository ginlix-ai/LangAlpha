/**
 * One chart's bar replay: the playhead, its playback, and what it draws.
 *
 * The chart keeps its own bars (the live tape) and owns every series; the
 * session decides which bars are on screen and hands them to the chart
 * through `ReplayHost`. A step forward appends the next bar (`step`), the way
 * a live tick does, so playback never re-sends the whole series; a jump,
 * a step back or the future toggled redraws (`draw`). What React reads off
 * the bars (overlays, layers) is handed over through `sync`, throttled while
 * playing, so a frame of playback re-renders nothing but the transport.
 *
 * A replay of a feed reads the live tape when it already reaches back past
 * the feed's start with lookback, and otherwise a tape of its own for the
 * feed's window (`fetchReplayTape`, or the host's cached `loadTape`); once the
 * live tape covers the window it wins over a tape still on the way. It asks
 * for its own only after the chart's first load for the symbol and interval
 * has settled (`liveLoaded`), so the ask carries the chart's price basis and
 * the chart's bars get their chance to cover the window first. Playback
 * state is a plain store the transport and readout subscribe to.
 */

import {
  LineStyle, PriceScaleMode,
  type IChartApi, type IPaneApi, type IPriceLine, type IRange, type ISeriesApi, type LogicalRange, type SeriesMarker, type Time,
} from 'lightweight-charts';
import type { RefObject } from 'react';
import type { ChartBar } from '@/lib/bars';
import { INTERVAL_SECONDS } from '@/lib/bars/chartConstants';
import { timezoneForSymbol } from '@/lib/bars/exchanges';
import type { ReplayFeed } from './replayFeed';
import {
  barIndexAt, chartClock, closedCountAt, DAY, fillCountAt, fillMarkers, isDailyInterval, layFeed, coverageNote,
  onClock, openBracketAt, prepareFeed, quoteAt, readoutAt, sessionCloseFor, shownMarkers, tapeCovers, timelineMarks, tradeBarFrom,
  type ClosedBracket, type OpenBracket, type PreparedFeed, type ReplayFill, type ReplayModel, type ReplayQuote, type ReplayReadout,
  type CoverageNote, type TimelineMarks,
} from './replayModel';
import { fetchReplayTape, ReplayTapeError, type ReplayTape, type ReplayTapeProblem, type ReplayTapeRequest } from './replayTape';
import { ReplaySegmentsPrimitive, type ReplaySegment } from './ReplaySegmentsPrimitive';

/** What the chart does for the session. */
export interface ReplayHost {
  /** Put `shown` on the series, and `future` after it greyed out, replacing what is there. */
  draw(shown: ChartBar[], future?: ChartBar[]): void;
  /**
   * Append bar `idx` of `tape` after the one before it, so the bars shown are
   * `tape[0..idx]`. `historical` when future bars sit after it on the series,
   * so the update replaces a greyed bar. The tape is not cut per step: that
   * is a copy of every bar each frame.
   */
  step(tape: ChartBar[], idx: number, historical: boolean): void;
  /** Hand the bars on screen to what reads them through React. */
  sync(shown: ChartBar[]): void;
  /**
   * Draw the live chart again, at `view` when it is still the chart it was, else at its default view.
   * Price axes fit their prices again but for the `fixed` ones, which the reader had fixed before the replay and which take their range back.
   */
  restore(view: LogicalRange | null, fixed: readonly FixedAxis[]): void;
}

/** Where the chart is: a replay is of one symbol at one interval on one clock. */
export interface ReplayContext {
  symbol: string;
  interval: string;
  chartTz?: string;
}

/** A replay a host asks for, with an account to play back. */
export interface ReplayRequest {
  /** Null while the feed loads, or when it could not be loaded. */
  feed: ReplayFeed | null;
  status: 'loading' | 'ready' | 'error';
  /** With `error`, the feed's own words for why, when it has any worth showing; else the replay says it generically. */
  error?: string | null;
  /** Leave the replay; the host drops its request. */
  onExit(): void;
  /** Move the chart to another of the feed's symbols. */
  onSymbol?(symbol: string): void;
}

export interface ReplayColors {
  up: string;
  down: string;
  /** A trade whose return the account does not know. */
  neutral: string;
}

/** The words the session draws on the chart. */
export interface ReplayLabels {
  fill(fill: ReplayFill): string;
  open(open: OpenBracket): string;
  closed(trip: ClosedBracket): string;
}

/** Bars per second at 1x. */
export const BASE_RATE = 2.5;
export const SPEEDS = [1, 2, 4, 8, 16, 32] as const;
/** A jump forward of up to this many bars is still appended bar by bar. */
const MAX_APPEND = 16;
/**
 * The longest gap between frames that playback makes up for. A tab in the
 * background gets no frames; coming back, it carries on from where it was
 * rather than jumping by the time it was away.
 */
const MAX_FRAME_GAP_MS = 250;
/** How often what React reads catches up with the bars while playing. */
const SYNC_MS = 150;
/** Where Follow keeps the playhead: this far from the right edge, as a share of the view. */
const FOLLOW_GUTTER = 0.12;

export interface ReplayState {
  active: boolean;
  mode: 'plain' | 'feed';
  /** `loading` while the feed or its bars are on the way. */
  status: 'loading' | 'ready' | 'error';
  error: 'feed' | 'bars' | null;
  /** With `error: 'feed'`, the feed's own words for why (`ReplayRequest.error`). */
  feedError: string | null;
  /** With `error: 'bars'`, what was wrong with them and the request window it concerns (`ReplayTapeError`). */
  tapeError: { problem: ReplayTapeProblem; window?: { from: string; to: string } } | null;
  idx: number;
  time: number | null;
  lo: number;
  hi: number;
  playing: boolean;
  speed: number;
  follow: boolean;
  showFuture: boolean;
  interval: string;
  symbol: string;
  feed: ReplayFeed | null;
  readout: ReplayReadout | null;
  /** The chart symbol's quote at the playhead, which the chart's header shows in place of the live one. */
  quote: ReplayQuote | null;
  timeline: TimelineMarks | null;
  /** The feed's records the bars cannot show on time (`coverageNote`), for the readout's footnote. */
  coverage: CoverageNote | null;
  hasPrevTrade: boolean;
  hasNextTrade: boolean;
}

const IDLE: ReplayState = {
  active: false, mode: 'plain', status: 'ready', error: null, feedError: null, tapeError: null, idx: -1, time: null, lo: 0, hi: 0,
  playing: false, speed: 4, follow: true, showFuture: false, interval: '1day', symbol: '',
  feed: null, readout: null, quote: null, timeline: null, coverage: null, hasPrevTrade: false, hasNextTrade: false,
};

const EMPTY_MARKERS: SeriesMarker<Time>[] = [];

/** What a ready replay publishes about its playhead, blank. */
const NO_PLAYHEAD = {
  idx: -1, time: null, lo: 0, hi: 0, readout: null, quote: null, timeline: null, coverage: null, hasPrevTrade: false, hasNextTrade: false,
} as const satisfies Partial<ReplayState>;

/**
 * Where the chart's view was, held by the bar at its left edge rather than by
 * index, since older history paged in during the replay moves every index.
 */
interface ViewAnchor {
  time: number;
  from: number;
  to: number;
}

function anchorView(tape: readonly ChartBar[], view: LogicalRange | null | undefined): ViewAnchor | null {
  if (!view || !tape.length) return null;
  const k = Math.max(0, Math.min(tape.length - 1, Math.round(view.from)));
  return { time: tape[k].time, from: view.from - k, to: view.to - k };
}

function resolveView(tape: readonly ChartBar[], anchor: ViewAnchor | null): LogicalRange | null {
  if (!anchor) return null;
  const k = barIndexAt(tape, anchor.time);
  if (k < 0 || tape[k].time !== anchor.time) return null;
  return { from: k + anchor.from, to: k + anchor.to } as LogicalRange;
}

/**
 * A price axis the reader fixed by dragging it, rather than one that fits its
 * prices. It holds the pane itself, since hiding RSI moves the rest up.
 */
export interface FixedAxis {
  pane: IPaneApi<Time>;
  mode: PriceScaleMode;
  range: IRange<number> | null;
}

function fixedAxes(chart: IChartApi | null): FixedAxis[] {
  return (chart?.panes() ?? []).flatMap((pane) => {
    const scale = pane.priceScale('right');
    const { autoScale, mode } = scale.options();
    return autoScale ? [] : [{ pane, mode, range: scale.getVisibleRange() }];
  });
}

/**
 * Gives the fixed axes of `chart` their ranges back, which a Fit all since has
 * let go of. Not one whose pane has gone (RSI hidden), nor one now in other
 * units, nor a log axis, which reads its range in prices but takes one in logs
 * of a base it keeps to itself (5.2.1).
 */
export function restoreAxes(chart: IChartApi | null, axes: readonly FixedAxis[]): void {
  const panes = chart?.panes() ?? [];
  for (const { pane, mode, range } of axes) {
    if (!range || mode === PriceScaleMode.Logarithmic || !panes.includes(pane)) continue;
    const scale = pane.priceScale('right');
    if (scale.options().mode === mode) scale.setVisibleRange(range);
  }
}

/** Every fill marker and closed-trip segment of a model, built once; a frame shows a prefix. */
interface ModelMarks {
  model: ReplayModel;
  markers: SeriesMarker<Time>[];
  segments: ReplaySegment[];
}

export type ReplayTapeLoader = (request: ReplayTapeRequest) => Promise<ReplayTape>;

/**
 * The moment the reader last put the playhead on, kept apart from the bar it
 * shows as: another symbol's bars may only come near it, and it is where the
 * replay goes back to on the first one's.
 */
interface Playhead {
  /** On `clock`, the zone the chart's times were written in. */
  time: number;
  clock: string;
  /** The bar stood for its whole date: a daily bar, or with a daily feed a date's last. */
  whole: boolean;
}

/** The zone a chart's times are written in. */
const clockOf = ({ symbol, chartTz }: ReplayContext): string => chartTz ?? timezoneForSymbol(symbol);

export class ReplaySession {
  private host: ReplayHost | null = null;
  private context: ReplayContext = { symbol: '', interval: '1day' };
  private request: ReplayRequest | null = null;

  private tape: ChartBar[] = [];
  /** The replay's own tape, under the key it was asked for, which names its price basis (`tapeKey`). */
  private own: ({ key: string } & ReplayTape) | null = null;
  private fetching: { key: string; abort: AbortController } | null = null;
  /** Bumped by every tape request and every cancel; a reply from an older one is dropped. */
  private tapeGen = 0;
  /** The tape whose read failed: not asked for again until the chart's own bars, the feed or the chart changes. */
  private failedKey: string | null = null;
  private prepared: { key: string; value: PreparedFeed } | null = null;
  private model: ReplayModel | null = null;
  /** The model's records its tape cannot show on time (`coverageNote`), found once per model. */
  private coverage: CoverageNote | null = null;
  /** The adjustment the chart's own bars are on, which the replay's own must share. */
  private priceTreatment: string | undefined;
  /** The chart's first load for this context has settled, with bars or without (`liveLoaded`). */
  private liveSettled = false;
  private timeline: TimelineMarks | null = null;

  private playhead: Playhead | null = null;
  private drawn: { tape: ChartBar[]; idx: number; future: boolean } | null = null;
  private entry: { anchor: ViewAnchor | null; fixed: FixedAxis[]; key: string; shift: boolean } | null = null;
  private syncTimer: ReturnType<typeof setTimeout> | null = null;
  private frame = 0;
  private lastFrame = 0;
  private carry = 0;
  private cameraMoving = false;
  /**
   * The view last asked of the chart, until its next paint. The chart applies a
   * visible range when it paints and reads back the old one until then, so a
   * second move in the same frame (a redraw holding the view, then Follow) must
   * start from what was asked, not from what is still on screen.
   */
  private viewAsked: LogicalRange | null = null;
  private viewFrame = 0;

  private priceLine: IPriceLine | null = null;
  private segments: ReplaySegmentsPrimitive | null = null;
  private segmentsOn: ISeriesApi<'Candlestick'> | null = null;
  private drawnCounts = { fills: -1, closed: -1, model: null as ReplayModel | null };
  private marks: ModelMarks | null = null;
  private markers: SeriesMarker<Time>[] = EMPTY_MARKERS;
  private colors: ReplayColors = { up: '#3FB950', down: '#F85149', neutral: '#9B9FA6' };
  private labels: ReplayLabels = {
    fill: (f) => `${f.side > 0 ? '+' : '-'}${f.qty}`,
    open: (o) => `${o.side > 0 ? 'L' : 'S'} ${o.qty}`,
    closed: (c) => (c.ret == null ? '' : `${(c.ret * 100).toFixed(1)}%`),
  };

  private state: ReplayState = IDLE;
  private readonly listeners = new Set<() => void>();
  private readonly markerListeners = new Set<() => void>();

  private readonly chart: () => IChartApi | null;
  private readonly series: () => ISeriesApi<'Candlestick'> | null;
  private readonly liveTape: () => ChartBar[];
  private readonly loadTape: ReplayTapeLoader;

  /**
   * The chart's own objects, read when the session acts, never when it is
   * made, and where a feed's own tape comes from (`fetchReplayTape` unless the
   * host caches it).
   */
  constructor(refs: {
    chart: RefObject<IChartApi | null>;
    series: RefObject<ISeriesApi<'Candlestick'> | null>;
    liveTape: RefObject<ChartBar[]>;
    loadTape?: ReplayTapeLoader;
  }) {
    this.chart = () => refs.chart.current;
    this.series = () => refs.series.current;
    this.liveTape = () => refs.liveTape.current;
    this.loadTape = refs.loadTape ?? fetchReplayTape;
  }

  // ── The store ──

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getState = (): ReplayState => this.state;

  subscribeMarkers = (listener: () => void): (() => void) => {
    this.markerListeners.add(listener);
    return () => this.markerListeners.delete(listener);
  };

  getMarkers = (): SeriesMarker<Time>[] => this.markers;

  get active(): boolean {
    return this.state.active;
  }

  /**
   * A feed replay picks its own window of bars (with lookback), so the chart's
   * history paging stands aside; a plain replay pages history as the chart does.
   */
  get ownsTape(): boolean {
    return this.state.active && this.state.mode === 'feed';
  }

  private publish(patch: Partial<ReplayState>): void {
    this.state = { ...this.state, ...patch };
    for (const listener of this.listeners) listener();
  }

  // ── Wiring ──

  connect(host: ReplayHost): () => void {
    this.host = host;
    return () => {
      if (this.host === host) this.host = null;
    };
  }

  setLook(colors: ReplayColors, labels: ReplayLabels): void {
    this.colors = colors;
    this.labels = labels;
    this.marks = null;
    if (this.state.active) {
      this.drawnCounts = { fills: -1, closed: -1, model: null };
      this.drawBrackets(this.state.idx);
    }
  }

  /**
   * The chart moved to another symbol, interval or clock. Everything the
   * replay showed was of the old one, so it pauses and goes blank in one
   * publish until the new bars are in, and goes back to its moment on them
   * (`playheadTime`).
   */
  setContext(context: ReplayContext): void {
    const was = this.context;
    this.context = context;
    if (was.symbol === context.symbol && was.interval === context.interval && was.chartTz === context.chartTz) return;
    this.cancelFetch();
    this.failedKey = null;
    this.priceTreatment = undefined;
    this.liveSettled = false;
    this.model = null;
    this.timeline = null;
    this.drawn = null;
    this.tape = [];
    if (this.state.active) this.blank({ symbol: context.symbol, interval: context.interval, status: 'loading', error: null });
  }

  /**
   * The chart's load for this context settled: with bars on `priceTreatment`
   * (the replay's own must match it, `fetchReplayTape`), or with none, which
   * leaves the basis open. Until the first one, a feed replay asks for no tape
   * of its own. The chart redraws after it, which picks the tape.
   */
  liveLoaded(priceTreatment: string | undefined): void {
    this.liveSettled = true;
    this.priceTreatment = priceTreatment;
  }

  /**
   * The chart dropped its bars to load them again: a replay on them stops and
   * waits at its time for the next `liveLoaded`, asking for no tape of its own
   * until then. One on its own tape plays on.
   */
  liveCleared(): void {
    this.liveSettled = false;
    this.failedKey = null;
    this.redraw();
  }

  private contextKey(): string {
    const { symbol, interval, chartTz } = this.context;
    return `${symbol}|${interval}|${chartTz ?? ''}`;
  }

  /** Follow the host's replay request: start a feed replay, take a new feed, or end on its removal. */
  setRequest(request: ReplayRequest | null): void {
    const before = this.request;
    this.request = request;
    if (!request) {
      if (before && this.state.active && this.state.mode === 'feed') this.stop();
      return;
    }
    let changed = false;
    if (!this.state.active || this.state.mode !== 'feed') {
      this.begin('feed');
      changed = true;
    }
    if (request.feed !== before?.feed) {
      this.cancelFetch();
      this.failedKey = null;
      this.prepared = null;
      this.model = null;
      this.timeline = null;
      this.own = null;
      this.playhead = null;
      this.drawn = null;
      this.blank({ feed: request.feed });
      changed = true;
    }
    if (changed || request.status !== before?.status || request.error !== before?.error) this.refresh();
  }

  // ── Entering and leaving ──

  private begin(mode: 'plain' | 'feed'): void {
    const scale = this.chart()?.timeScale();
    if (!this.state.active) {
      const shift = scale?.options().shiftVisibleRangeOnNewBar ?? true;
      // Follow, not the time scale, decides when the view moves.
      scale?.applyOptions({ shiftVisibleRangeOnNewBar: false });
      const anchor = mode === 'plain' ? anchorView(this.liveTape(), this.view()) : null;
      const fixed = mode === 'plain' ? fixedAxes(this.chart()) : [];
      this.entry = { anchor, fixed, key: this.contextKey(), shift };
    }
    this.publish({
      ...IDLE, active: true, mode, status: 'loading', speed: this.state.speed,
      symbol: this.context.symbol, interval: this.context.interval,
    });
  }

  /** Plain bar replay on the bars the chart has, starting about 60% into the view. */
  startPlain(): void {
    if (this.state.active) return;
    const tape = this.liveTape();
    if (!tape.length) return;
    // The visible range runs past the last bar into the right margin; place T
    // among the bars actually on screen.
    const range = this.view();
    const from = range ? Math.max(0, range.from) : 0;
    const to = range ? Math.min(tape.length - 1, range.to) : tape.length - 1;
    const at = Math.round(from + Math.max(0, to - from) * 0.6);
    this.begin('plain');
    this.refresh(Math.max(0, Math.min(tape.length - 1, at)));
  }

  /** Leave the replay. A feed replay asks its host, whose dropped request ends it. */
  exit(): void {
    if (!this.state.active) return;
    if (this.state.mode === 'feed' && this.request) {
      this.request.onExit();
      return;
    }
    this.stop();
  }

  private stop(): void {
    this.pause();
    this.cancelFetch();
    this.clearBrackets();
    const entry = this.entry;
    this.entry = null;
    this.tape = [];
    this.own = null;
    this.model = null;
    this.timeline = null;
    this.drawn = null;
    this.playhead = null;
    this.publish({ ...IDLE, speed: this.state.speed });
    const scale = this.chart()?.timeScale();
    scale?.applyOptions({ shiftVisibleRangeOnNewBar: entry?.shift ?? true });
    const same = entry?.key === this.contextKey() ? entry : null;
    this.host?.restore(same && resolveView(this.liveTape(), same.anchor), same?.fixed ?? []);
  }

  // ── Tape ──

  /**
   * The chart's bars changed (a load, older history, an indicator change), or
   * the replay's did: pick the tape and draw the playhead again. False when no
   * replay is on, so the chart draws its own bars.
   */
  redraw(): boolean {
    if (!this.state.active) return false;
    this.drawn = null;
    this.refresh();
    return true;
  }

  /**
   * The playhead's moment on the chart's clock: the same instant; with a daily
   * feed, or from a bar that stood for its whole date, the same date, whatever
   * the clock. An instant on a daily chart is on the earlier of its dates on
   * the two clocks: the other is a day this venue has yet to trade, or the
   * one the instant's own had yet to.
   */
  private playheadTime({ time, clock, whole }: Playhead): number {
    if (whole) return time - (time % DAY) + DAY - 1;
    if (isDailyInterval(this.request?.feed?.interval ?? '')) return time;
    const here = onClock(time, clock, clockOf(this.context));
    return isDailyInterval(this.context.interval) ? Math.min(time, here) : here;
  }

  /**
   * The bar a kept playhead shows on, the last at or before its moment. Where
   * the window's first bar opens after it (another venue's next session), that
   * is the bar before the window, from before the account began, so changing
   * the chart never moves the replay on; a tape with no bar so early leaves
   * only its first.
   */
  private barFor(playhead: Playhead, lo: number, hi: number): number {
    const i = barIndexAt(this.tape, this.playheadTime(playhead));
    return i < lo ? Math.max(0, lo - 1) : Math.min(hi, i);
  }

  /** Pick the tape and show the playhead on it: on bar `from` of it, else where it was, else at the window's start. */
  private refresh(from?: number): void {
    const tape = this.pickTape();
    if (tape !== this.tape) {
      this.tape = tape;
      this.model = null;
      this.timeline = null;
      this.drawn = null;
    }
    if (!tape.length) {
      if (this.host && this.drawn?.tape !== tape) {
        this.host.draw([]);
        this.drawn = { tape, idx: -1, future: false };
      }
      if (this.state.idx >= 0 || this.state.playing || this.state.quote || this.state.readout) this.blank();
      else this.clearBrackets();
      return;
    }
    this.layModel();
    if (this.model?.empty && this.refuse()) return;
    const { lo, hi } = this.bounds();
    const { playhead } = this;
    const idx = from ?? (playhead ? this.barFor(playhead, lo, hi) : lo);
    this.publish({
      status: 'ready', error: null, feedError: null, tapeError: null, lo, hi, timeline: this.timeline, coverage: this.coverage,
      feed: this.request?.feed ?? null,
    });
    this.show(idx, true, from == null && playhead != null);
    if (!playhead && this.state.mode === 'feed') this.placeCamera(idx, true);
  }

  /**
   * No bar of the tape falls in the feed's window (`ReplayModel.empty`): the
   * bars stop before its start, as a tape of lookback alone does, or begin
   * after its end. Bars missing inside the window only delay what the account
   * did (`coverageNote`), so this is the one coverage failure. False when
   * there is no replay to refuse.
   */
  private refuse(): boolean {
    const prepared = this.model?.prepared;
    if (!prepared || !this.request?.feed) return false;
    const date = (t: number) => new Date(Math.floor(t / 86400) * 86400 * 1000).toISOString().slice(0, 10);
    const window = { from: date(prepared.start), to: date(prepared.end) };
    console.warn(`Replay bars: no ${this.context.symbol} bars from ${window.from} to ${window.to}`);
    this.tape = [];
    this.model = null;
    this.coverage = null;
    this.timeline = null;
    this.host?.draw([]);
    this.drawn = { tape: this.tape, idx: -1, future: false };
    this.blank({ status: 'error', error: 'bars', tapeError: { problem: 'empty', window } });
    return true;
  }

  /** The window, and the basis its bars are asked on: a tape on another basis is another tape. */
  private tapeKey(feed: ReplayFeed): string {
    return `${this.contextKey()}|${feed.start}|${feed.end}|${this.priceTreatment ?? ''}`;
  }

  private pickTape(): ChartBar[] {
    const live = this.liveTape();
    if (this.state.mode === 'plain') return live;
    const request = this.request;
    if (!request || request.status !== 'ready' || !request.feed) {
      const failed = request?.status === 'error';
      this.publish({ status: failed ? 'error' : 'loading', error: failed ? 'feed' : null, feedError: failed ? request.error ?? null : null });
      return [];
    }
    const key = this.tapeKey(request.feed);
    const prepared = this.prepare(request.feed);
    // The chart's own bars, once they reach back far enough, over a tape of the replay's own. Until
    // its load for this context settles, what it holds may still be the last symbol's.
    if (this.liveSettled && tapeCovers(live, prepared, INTERVAL_SECONDS[this.context.interval] ?? 60)) {
      this.cancelFetch();
      return live;
    }
    if (this.own?.key === key) return this.own.bars;
    // Not before the chart's own load has said what basis its bars are on, and whether they cover the window.
    if (!this.liveSettled) {
      this.publish({ status: 'loading', error: null, feedError: null, tapeError: null });
      return [];
    }
    if (this.failedKey === key) return [];
    if (this.fetching?.key !== key) {
      this.cancelFetch();
      const gen = ++this.tapeGen;
      const abort = new AbortController();
      this.fetching = { key, abort };
      const current = () => !abort.signal.aborted && gen === this.tapeGen;
      const { symbol, interval, chartTz } = this.context;
      const { priceTreatment } = this;
      this.loadTape({ symbol, interval, chartTz, priceTreatment, start: prepared.start, end: prepared.end, signal: abort.signal }).then(
        (read) => {
          if (!current()) return;
          this.fetching = null;
          this.own = { key, ...read };
          this.drawn = null;
          this.refresh();
        },
        (error: unknown) => {
          if (!current()) return;
          console.warn('Replay bars failed to load:', error);
          this.fetching = null;
          this.failedKey = key;
          const tapeError = error instanceof ReplayTapeError
            ? { problem: error.problem, window: error.window }
            : { problem: 'failed' as const };
          this.blank({ status: 'error', error: 'bars', tapeError });
        },
      );
    }
    this.publish({ status: 'loading', error: null, feedError: null, tapeError: null });
    return [];
  }

  /** Let go of the tape request in flight, if any; its reply, should one still come, is dropped. */
  private cancelFetch(): void {
    this.fetching?.abort.abort();
    this.fetching = null;
    this.tapeGen++;
  }

  /**
   * Nothing of the playhead stands: pause and blank the quote, readout,
   * timeline and date, with `patch`, in one publish, so no reader sees a
   * value from the bars, symbol or feed that were.
   */
  private blank(patch: Partial<ReplayState> = {}): void {
    this.halt();
    this.cancelSync();
    this.clearBrackets();
    this.publish({ ...NO_PLAYHEAD, playing: false, ...patch });
  }

  private prepare(feed: ReplayFeed): PreparedFeed {
    const { interval } = this.context;
    const tz = clockOf(this.context);
    const key = `${interval}|${tz}`;
    if (this.prepared?.key !== key || this.prepared.value.feed !== feed) {
      // The feed's times are read on the feed's own clock: a daily feed's are dates, whatever the chart's interval.
      this.prepared = { key, value: prepareFeed(feed, chartClock(feed.interval, tz), interval) };
    }
    return this.prepared.value;
  }

  private layModel(): void {
    const feed = this.request?.feed;
    if (this.state.mode !== 'feed' || !feed) {
      this.model = null;
      this.coverage = null;
      return;
    }
    // The replay's own bars say their own basis: the chart may have none to go by.
    const priceTreatment = this.own && this.own.bars === this.tape ? this.own.priceTreatment : this.priceTreatment;
    if (this.model?.tape === this.tape && this.model.priceTreatment === priceTreatment) return;
    const { symbol, chartTz } = this.context;
    this.model = layFeed(this.prepare(feed), this.tape, symbol, sessionCloseFor(symbol, chartTz), priceTreatment);
    this.coverage = coverageNote(this.model);
    this.timeline = timelineMarks(this.model);
    this.drawnCounts = { fills: -1, closed: -1, model: null };
  }

  private bounds(): { lo: number; hi: number } {
    if (this.model) return { lo: this.model.lo, hi: this.model.hi };
    return { lo: 0, hi: this.tape.length - 1 };
  }

  // ── The playhead ──

  /** Put the playhead on bar `target` of the window. */
  private present(target: number): void {
    const { lo, hi } = this.bounds();
    this.show(Math.max(lo, Math.min(hi, target)));
  }

  /** Show bar `idx` as the last one; `keep` leaves the playhead's moment where the reader put it. */
  private show(idx: number, force = false, keep = false): void {
    const host = this.host;
    const tape = this.tape;
    if (!host || !tape.length) return;
    const { hi } = this.bounds();
    const { time } = tape[idx];
    // Before the draw, which a seek to the bar already shown skips: that is the reader's choice of it too.
    if (!keep) {
      const { interval } = this.context;
      const datedFeed = isDailyInterval(this.request?.feed?.interval ?? '');
      const endsDate = idx + 1 >= tape.length || Math.floor(tape[idx + 1].time / DAY) !== Math.floor(time / DAY);
      this.playhead = { time, clock: clockOf(this.context), whole: isDailyInterval(interval) || (datedFeed && endsDate) };
    }
    const future = this.state.showFuture;
    const drawn = this.drawn;
    const scale = this.chart()?.timeScale();
    const view = scale ? this.view() : null;
    if (!force && drawn && drawn.tape === tape && drawn.future === future && idx === drawn.idx) {
      if (idx >= hi && this.state.playing) this.pause();
      return;
    }
    // Taking the last greyed bar is a draw: with no future left, the chart shows its last price again.
    const append = !force && drawn && drawn.tape === tape && drawn.future === future && idx > drawn.idx && idx - drawn.idx <= MAX_APPEND
      && !(future && idx === tape.length - 1);
    if (append) {
      for (let j = drawn.idx + 1; j <= idx; j++) host.step(tape, j, future);
    } else {
      this.cancelSync();
      host.draw(tape.slice(0, idx + 1), future ? tape.slice(idx + 1) : undefined);
      // New data re-anchors the view on its last bar; hold it where it was, for Follow to move.
      if (view) this.setView(view);
    }
    this.drawn = { tape, idx, future };
    if (append) this.scheduleSync();
    if (this.state.follow) this.placeCamera(idx, false);
    this.drawBrackets(idx);
    const model = this.model;
    this.publish({
      idx,
      time,
      readout: model ? readoutAt(model, idx) : null,
      quote: quoteAt(tape, idx, this.context.interval),
      hasPrevTrade: model ? tradeBarFrom(model, idx, -1) != null : false,
      hasNextTrade: model ? tradeBarFrom(model, idx, 1) != null : false,
    });
    if (idx >= hi && this.state.playing) this.pause();
  }

  private setView(range: LogicalRange): void {
    const scale = this.chart()?.timeScale();
    if (!scale) return;
    this.cameraMoving = true;
    scale.setVisibleLogicalRange(range);
    this.cameraMoving = false;
    this.viewAsked = range;
    if (!this.viewFrame) {
      this.viewFrame = requestAnimationFrame(() => {
        this.viewFrame = 0;
        this.viewAsked = null;
      });
    }
  }

  /** The chart's view as it will be at its next paint (see `viewAsked`). */
  private view(): LogicalRange | null {
    return this.viewAsked ?? this.chart()?.timeScale().getVisibleLogicalRange() ?? null;
  }

  /**
   * Keep the playhead in view near the right edge; `always` places it there
   * even when it is in view. In view means clear of both edges: a jump back
   * redraws fewer bars, and the time scale holds the old view only as far as
   * putting the new last bar, the playhead, at its left edge.
   */
  private placeCamera(idx: number, always: boolean): void {
    const range = this.view();
    if (!range) return;
    const span = Math.max(10, range.to - range.from);
    const gutter = span * FOLLOW_GUTTER;
    if (!always && idx >= range.from + gutter && idx <= range.to - gutter) return;
    this.setView({ from: idx + gutter - span, to: idx + gutter } as LogicalRange);
  }

  /** A pan or zoom by hand: the reader has taken the camera. */
  noteManualCamera(): void {
    if (this.state.active && this.state.follow && !this.cameraMoving) this.publish({ follow: false });
  }

  seek(idx: number): void {
    if (!this.state.active || !this.tape.length) return;
    this.present(idx);
  }

  /** Seek a share of the way through the replay's window. */
  seekFraction(fraction: number): void {
    const { lo, hi } = this.state;
    this.seek(Math.round(lo + Math.max(0, Math.min(1, fraction)) * (hi - lo)));
  }

  stepBy(bars: number): void {
    this.pause();
    // Before the window (`barFor`) there is no way back, and its first bar is ahead.
    if (bars < 0 && this.state.idx <= this.state.lo) return;
    this.seek(this.state.idx + bars);
  }

  jumpTrade(dir: 1 | -1): void {
    if (!this.model) return;
    const bar = tradeBarFrom(this.model, this.state.idx, dir);
    if (bar == null) return;
    this.pause();
    this.seek(bar);
  }

  setSpeed(speed: number): void {
    this.publish({ speed });
  }

  setFollow(follow: boolean): void {
    this.publish({ follow });
    if (follow && this.state.idx >= 0) this.placeCamera(this.state.idx, true);
  }

  setShowFuture(showFuture: boolean): void {
    this.publish({ showFuture });
    if (this.state.idx >= 0) this.show(this.state.idx, true, true);
  }

  // ── Playback ──

  toggle(): void {
    if (this.state.playing) this.pause();
    else this.play();
  }

  /** Play on from the playhead. A window of one bar has nowhere to play to. */
  play(): void {
    if (!this.state.active || this.state.playing || !this.tape.length || this.state.hi <= this.state.lo) return;
    // From the end, play again from the start.
    if (this.state.idx >= this.state.hi) this.present(this.state.lo);
    this.publish({ playing: true });
    this.lastFrame = performance.now();
    this.carry = 0;
    this.frame = requestAnimationFrame(this.tick);
  }

  /** Stop the clock without telling anyone; `pause` and `blank` publish. */
  private halt(): void {
    if (this.frame) cancelAnimationFrame(this.frame);
    this.frame = 0;
  }

  pause(): void {
    this.halt();
    if (!this.state.playing) return;
    this.publish({ playing: false });
    this.flushSync();
  }

  private tick = (now: number): void => {
    if (!this.state.playing) return;
    this.carry += (Math.min(MAX_FRAME_GAP_MS, Math.max(0, now - this.lastFrame)) / 1000) * BASE_RATE * this.state.speed;
    this.lastFrame = now;
    const bars = Math.floor(this.carry);
    if (bars > 0) {
      this.carry -= bars;
      this.present(this.state.idx + bars);
    }
    if (this.state.playing) this.frame = requestAnimationFrame(this.tick);
  };

  private scheduleSync(): void {
    if (!this.state.playing) {
      this.flushSync();
      return;
    }
    if (this.syncTimer) return;
    this.syncTimer = setTimeout(() => {
      this.syncTimer = null;
      this.flushSync();
    }, SYNC_MS);
  }

  private cancelSync(): void {
    if (this.syncTimer) clearTimeout(this.syncTimer);
    this.syncTimer = null;
  }

  private flushSync(): void {
    this.cancelSync();
    const drawn = this.drawn;
    if (drawn && drawn.idx >= 0) this.host?.sync(drawn.tape.slice(0, drawn.idx + 1));
  }

  // ── Fills, the open position and closed trips ──

  /** The model's markers and segments, built once per model and look. */
  private marksFor(model: ReplayModel): ModelMarks {
    if (this.marks?.model === model) return this.marks;
    const { colors, labels } = this;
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
    const { up, down, neutral } = this.colors;
    return ret == null ? neutral : ret >= 0 ? up : down;
  }

  private drawBrackets(idx: number): void {
    const model = this.model;
    if (!model || idx < 0) {
      this.clearBrackets();
      return;
    }
    const marks = this.marksFor(model);
    const counts = this.drawnCounts;
    const fills = fillCountAt(model, idx);
    if (counts.model !== model || counts.fills !== fills) {
      this.markers = shownMarkers(model, marks.markers, fills);
      for (const listener of this.markerListeners) listener();
    }
    const closed = closedCountAt(model, idx);
    const series = this.series();
    if (!series) {
      this.drawnCounts = { fills, closed: -1, model };
      return;
    }
    if (counts.model !== model || counts.closed !== closed) {
      if (this.segmentsOn !== series) {
        this.detachSegments();
        this.segments = new ReplaySegmentsPrimitive();
        series.attachPrimitive(this.segments);
        this.segmentsOn = series;
      }
      this.segments?.setSegments(marks.segments.slice(0, closed));
    }
    this.drawnCounts = { fills, closed, model };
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
      title: this.labels.open(open),
    };
    if (this.priceLine) this.priceLine.applyOptions(options);
    else this.priceLine = series.createPriceLine(options);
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

  private clearBrackets(): void {
    this.removePriceLine();
    this.detachSegments();
    this.drawnCounts = { fills: -1, closed: -1, model: null };
    if (this.markers !== EMPTY_MARKERS) {
      this.markers = EMPTY_MARKERS;
      for (const listener of this.markerListeners) listener();
    }
  }

  /** The chart is going away: stop the clock and let go of its objects. */
  dispose(): void {
    this.halt();
    this.cancelSync();
    if (this.viewFrame) cancelAnimationFrame(this.viewFrame);
    this.viewFrame = 0;
    this.viewAsked = null;
    this.cancelFetch();
    this.priceLine = null;
    this.segments = null;
    this.segmentsOn = null;
  }
}
