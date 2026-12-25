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
 * The replay steps through the chart's own bars, older history paged in
 * while it runs included. Playback state is a plain store the transport
 * subscribes to.
 */

import { PriceScaleMode, type IChartApi, type IPaneApi, type IRange, type LogicalRange, type Time } from 'lightweight-charts';
import type { RefObject } from 'react';
import type { ChartBar } from '@/lib/bars';
import { barIndexAt, quoteAt, type ReplayQuote } from './replayModel';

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
  /** `loading` while the chart's bars are on the way. */
  status: 'loading' | 'ready';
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
  /** The chart symbol's quote at the playhead, which the chart's header shows in place of the live one. */
  quote: ReplayQuote | null;
}

const IDLE: ReplayState = {
  active: false, status: 'ready', idx: -1, time: null, lo: 0, hi: 0,
  playing: false, speed: 4, follow: true, showFuture: false, interval: '1day', symbol: '', quote: null,
};

/** What a ready replay publishes about its playhead, blank. */
const NO_PLAYHEAD = {
  idx: -1, time: null, lo: 0, hi: 0, quote: null,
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

export class ReplaySession {
  private host: ReplayHost | null = null;
  private context: ReplayContext = { symbol: '', interval: '1day' };

  private tape: ChartBar[] = [];
  private time: number | null = null;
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

  private state: ReplayState = IDLE;
  private readonly listeners = new Set<() => void>();

  private readonly chart: () => IChartApi | null;
  private readonly liveTape: () => ChartBar[];

  /** The chart's own objects, read when the session acts, never when it is made. */
  constructor(refs: {
    chart: RefObject<IChartApi | null>;
    liveTape: RefObject<ChartBar[]>;
  }) {
    this.chart = () => refs.chart.current;
    this.liveTape = () => refs.liveTape.current;
  }

  // ── The store ──

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getState = (): ReplayState => this.state;

  get active(): boolean {
    return this.state.active;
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

  /**
   * The chart moved to another symbol, interval or clock. Everything the
   * replay showed was of the old one, so it pauses and goes blank in one
   * publish until the new bars are in; the time it was at is kept to start
   * from again.
   */
  setContext(context: ReplayContext): void {
    const was = this.context;
    this.context = context;
    if (was.symbol === context.symbol && was.interval === context.interval && was.chartTz === context.chartTz) return;
    this.drawn = null;
    this.tape = [];
    if (this.state.active) this.blank({ symbol: context.symbol, interval: context.interval, status: 'loading' });
  }

  private contextKey(): string {
    const { symbol, interval, chartTz } = this.context;
    return `${symbol}|${interval}|${chartTz ?? ''}`;
  }

  // ── Entering and leaving ──

  private begin(): void {
    const scale = this.chart()?.timeScale();
    const shift = scale?.options().shiftVisibleRangeOnNewBar ?? true;
    // Follow, not the time scale, decides when the view moves.
    scale?.applyOptions({ shiftVisibleRangeOnNewBar: false });
    this.entry = { anchor: anchorView(this.liveTape(), this.view()), fixed: fixedAxes(this.chart()), key: this.contextKey(), shift };
    this.publish({
      ...IDLE, active: true, status: 'loading', speed: this.state.speed,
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
    this.begin();
    this.time = tape[Math.max(0, Math.min(tape.length - 1, at))].time;
    this.refresh();
  }

  /** Leave the replay and give the chart back its live bars. */
  exit(): void {
    if (!this.state.active) return;
    this.stop();
  }

  private stop(): void {
    this.pause();
    const entry = this.entry;
    this.entry = null;
    this.tape = [];
    this.drawn = null;
    this.time = null;
    this.publish({ ...IDLE, speed: this.state.speed });
    const scale = this.chart()?.timeScale();
    scale?.applyOptions({ shiftVisibleRangeOnNewBar: entry?.shift ?? true });
    const same = entry?.key === this.contextKey() ? entry : null;
    this.host?.restore(same && resolveView(this.liveTape(), same.anchor), same?.fixed ?? []);
  }

  // ── Tape ──

  /**
   * The chart's bars changed (a load, older history, an indicator change):
   * draw the playhead again on them. False when no replay is on, so the
   * chart draws its own bars.
   */
  redraw(): boolean {
    if (!this.state.active) return false;
    this.drawn = null;
    this.refresh();
    return true;
  }

  private refresh(): void {
    const tape = this.liveTape();
    if (tape !== this.tape) {
      this.tape = tape;
      this.drawn = null;
    }
    if (!tape.length) {
      if (this.host && this.drawn?.tape !== tape) {
        this.host.draw([]);
        this.drawn = { tape, idx: -1, future: false };
      }
      if (this.state.idx >= 0 || this.state.playing || this.state.quote) this.blank();
      return;
    }
    const { lo, hi } = this.bounds();
    const idx = this.time == null
      ? lo
      : Math.max(lo, Math.min(hi, barIndexAt(tape, this.time)));
    this.publish({ status: 'ready', lo, hi });
    this.present(idx, true);
  }

  /**
   * Nothing of the playhead stands: pause and blank the quote, timeline and
   * date, with `patch`, in one publish, so no reader sees a value from the
   * bars or symbol that were.
   */
  private blank(patch: Partial<ReplayState> = {}): void {
    this.halt();
    this.cancelSync();
    this.publish({ ...NO_PLAYHEAD, playing: false, ...patch });
  }

  private bounds(): { lo: number; hi: number } {
    return { lo: 0, hi: this.tape.length - 1 };
  }

  // ── The playhead ──

  /** Show bar `target` as the last one. */
  private present(target: number, force = false): void {
    const host = this.host;
    const tape = this.tape;
    if (!host || !tape.length) return;
    const { lo, hi } = this.bounds();
    const idx = Math.max(lo, Math.min(hi, target));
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
    this.time = tape[idx].time;
    if (this.state.follow) this.placeCamera(idx, false);
    this.publish({
      idx,
      time: this.time,
      quote: quoteAt(tape, idx, this.context.interval),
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
    this.seek(this.state.idx + bars);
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
    if (this.state.idx >= 0) this.present(this.state.idx, true);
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

  /** The chart is going away: stop the clock. */
  dispose(): void {
    this.halt();
    this.cancelSync();
    if (this.viewFrame) cancelAnimationFrame(this.viewFrame);
    this.viewFrame = 0;
    this.viewAsked = null;
  }
}
