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
 *
 * A replay of an account still going on (`ReplayFeed.open`) plays a tape of
 * its own, never the chart's, since its newest bars are still forming. The
 * same account brought up to date (`ReplayRequest.account`, `continuesFeed`)
 * replaces the feed in place: the playhead, the view and the bars drawn stay,
 * a playhead at the end moves on with it, and the tape is brought to the new
 * end (`OwnTape.reach`). A newer answer of the same feed
 * (`ReplayRequest.updatedAt`) asks again too, since bars late at the last one
 * may be in by now. Once the account stops, the replay keeps that tape.
 */

import {
  PriceScaleMode,
  type IChartApi, type IPaneApi, type IRange, type ISeriesApi, type LogicalRange, type SeriesMarker, type Time,
} from 'lightweight-charts';
import type { RefObject } from 'react';
import type { ChartBar } from '@/lib/bars';
import { INTERVAL_SECONDS } from '@/lib/bars/chartConstants';
import { timezoneForSymbol } from '@/lib/bars/exchanges';
import { isRebuilt } from '@/lib/bars/seriesBasis';
import { utcMsToChartSec } from '@/lib/utils';
import { OwnTape, type TapeReach } from './OwnTape';
import { previousCloses, type DailyCloses } from './previousClose';
import type { ReplayFeed } from './replayFeed';
import {
  barIndexAt, chartClock, continuesFeed, DAY, isDailyInterval, layFeed, coverageNote,
  onClock, prepareFeed, quoteAt, readoutAt, sessionCloseFor, stretchAt, tapeCovers, timelineMarks, tradeBarFrom,
  type PreparedFeed, type ReplayModel, type ReplayQuote, type ReplayReadout,
  type CoverageNote, type TimelineMarks,
} from './replayModel';
import { fetchReplayTape, type ReplayTape, type ReplayTapeLoader } from './replayTape';
import { ReplayBrackets, type ReplayLook } from './ReplayBrackets';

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
  /** Names what is replayed, whatever its title says: a feed under another name is another replay. */
  account: string;
  /** Null while the feed loads, or when it could not be loaded. */
  feed: ReplayFeed | null;
  /**
   * When the feed was last read, in ms. A newer read of a feed still going on
   * asks for its newest bars, whether or not the feed itself changed.
   */
  updatedAt?: number;
  /** A feed still going on could not be read again: its newest records may be missing. */
  stale?: boolean;
  status: 'loading' | 'ready' | 'error';
  /** With `error`, the feed's own words for why, when it has any worth showing; else the replay says it generically. */
  error?: string | null;
  /** With `error`, reads the feed again, where that could help. */
  onRetry?(): void;
  /** Leave the replay; the host drops its request. Null on a page about the replay, which leaving would leave with nothing: no Exit is offered. */
  onExit: (() => void) | null;
  /** Move the chart to another of the feed's symbols. */
  onSymbol?(symbol: string): void;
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
  tapeError: OwnTape['problem'];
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
  /** When an account still going on was priced (`ReplayFeed.open.asOf`), on the chart's clock; null for one that is not. */
  openAsOf: number | null;
  /** What of an account still going on is missing, so the end shown is not the newest: its feed (`ReplayRequest.stale`), or the bars its newest records show on (`OwnTape.behind`, or none there yet). */
  stale: 'records' | 'prices' | null;
  /** The stretch the playhead is in (`stretchAt`), whose figures the readout shows; -1 for none. */
  stretch: number;
}

const IDLE: ReplayState = {
  active: false, mode: 'plain', status: 'ready', error: null, feedError: null, tapeError: null, idx: -1, time: null, lo: 0, hi: 0,
  playing: false, speed: 4, follow: true, showFuture: false, interval: '1day', symbol: '',
  feed: null, readout: null, quote: null, timeline: null, coverage: null, hasPrevTrade: false, hasNextTrade: false, openAsOf: null, stale: null, stretch: -1,
};

/** What is published of a replay with no bars to play: on the way, or why there are none. */
type NoTape = Pick<ReplayState, 'status' | 'error' | 'feedError' | 'tapeError'>;

/** What a ready replay publishes about its playhead, blank. */
const NO_PLAYHEAD = {
  idx: -1, time: null, lo: 0, hi: 0, readout: null, quote: null, timeline: null, coverage: null, hasPrevTrade: false, hasNextTrade: false, stretch: -1,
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
  /**
   * Put at the window's last bar, by the reader or by playback. Of an account
   * still going on, it stays at the end as the end moves; a move to other
   * bars keeps it, since the bar it lands on there says nothing of the reader.
   */
  end: boolean;
}

/** The zone a chart's times are written in. */
const clockOf = ({ symbol, chartTz }: ReplayContext): string => chartTz ?? timezoneForSymbol(symbol);

export class ReplaySession {
  private host: ReplayHost | null = null;
  private context: ReplayContext = { symbol: '', interval: '1day' };
  private request: ReplayRequest | null = null;

  private tape: ChartBar[] = [];
  /** The adjustment the tape's prices are on. */
  private basis: string | undefined;
  /**
   * The replay's own tape, loading, loaded or failed, for a feed the chart's
   * bars do not cover. It is of this chart, feed and price basis: what changes
   * one of them drops it (`dropOwn`).
   */
  private own: OwnTape | null = null;
  private prepared: { key: string; value: PreparedFeed } | null = null;
  private model: ReplayModel | null = null;
  /** The model's records its tape cannot show on time (`coverageNote`), found once per model. */
  private coverage: CoverageNote | null = null;
  /** The adjustment the chart's own bars are on, which the replay's own must share. */
  private priceTreatment: string | undefined;
  /** The symbol's daily closes, once read, and what they make of an intraday tape (`previousCloses`). */
  private daily: DailyCloses | null = null;
  private closes: { tape: ChartBar[]; length: number; daily: DailyCloses | null; before: (number | null)[] } | null = null;
  /** The chart's first load for this context has settled, with bars or without (`liveLoaded`). */
  private liveSettled = false;
  private timeline: TimelineMarks | null = null;
  /**
   * Seconds between reads of the feed, of an account still going on or one
   * that was when its replay began: it plays a tape of its own to the end,
   * where a finished one takes the chart's bars. Undefined for a finished one.
   */
  private pace: number | undefined;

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

  private readonly brackets: ReplayBrackets;

  private state: ReplayState = IDLE;
  private readonly listeners = new Set<() => void>();

  private readonly chart: () => IChartApi | null;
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
    this.brackets = new ReplayBrackets(() => refs.series.current);
    this.liveTape = () => refs.liveTape.current;
    this.loadTape = refs.loadTape ?? fetchReplayTape;
  }

  // ── The store ──

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getState = (): ReplayState => this.state;

  subscribeMarkers = (listener: () => void): (() => void) => this.brackets.subscribe(listener);

  getMarkers = (): SeriesMarker<Time>[] => this.brackets.getMarkers();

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

  setLook(look: ReplayLook): void {
    this.brackets.setLook(look);
    if (this.state.active) this.brackets.draw(this.model, this.state.idx);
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
    this.dropOwn();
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
    if (priceTreatment !== this.priceTreatment) this.dropOwn();
    this.priceTreatment = priceTreatment;
  }

  /**
   * The chart dropped its bars to load them again: a replay on them stops and
   * waits at its time for the next `liveLoaded`, asking for no tape of its own
   * until then. One on its own tape plays on; one whose own bars are not in,
   * on the way or failed, asks for them again then.
   */
  liveCleared(): void {
    this.liveSettled = false;
    if (!this.own?.bars.length) this.dropOwn();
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
    const sameAccount = request.account === before?.account;
    const same = sameAccount && request.feed === before.feed;
    // The same account read again: of one still going on, any newer read; of one that stopped, only a new feed.
    const newer = same
      ? !!request.feed?.open && (request.updatedAt ?? 0) > (before.updatedAt ?? 0)
      : sameAccount && !!before.feed && !!request.feed && continuesFeed(before.feed, request.feed);
    if (!changed && newer && request.feed) {
      this.pace = request.feed.open?.refresh ?? this.pace;
      if (this.own?.problem) this.dropOwn();
      this.own?.reach(this.reachOf(request.feed));
      changed = !same || !this.own;
    } else if (!same) {
      this.pace = request.feed?.open?.refresh;
      this.dropOwn();
      this.prepared = null;
      this.model = null;
      this.timeline = null;
      this.playhead = null;
      this.drawn = null;
      this.blank({ feed: request.feed });
      changed = true;
    }
    if (changed || request.status !== before?.status || request.error !== before?.error) this.refresh();
    const stale = this.staleness();
    if (this.state.stale !== stale) this.publish({ stale });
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
      this.request.onExit?.();
      return;
    }
    this.stop();
  }

  private stop(): void {
    this.pause();
    this.dropOwn();
    this.brackets.clear();
    const entry = this.entry;
    this.entry = null;
    this.tape = [];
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

  /** Pick the tape and show the playhead on it: on bar `from` of it, else where it was, else where a replay opens. */
  private refresh(from?: number): void {
    const picked = this.pickTape();
    const tape = 'bars' in picked ? picked.bars : [];
    if (tape !== this.tape) {
      this.tape = tape;
      this.model = null;
      this.timeline = null;
      this.drawn = null;
    }
    if (!('bars' in picked) || !tape.length) {
      this.host?.draw([]);
      this.drawn = { tape, idx: -1, future: false };
      // Last, since what hears it may end the replay, and the chart is its own again then.
      this.blank('bars' in picked ? {} : picked);
      return;
    }
    this.basis = picked.priceTreatment;
    this.layModel();
    if (this.model?.empty && this.refuse()) return;
    const { lo, hi } = this.bounds();
    const { playhead } = this;
    // One still going on opens where it is now, one that is over at its start. A playhead at the end moves on with it, to the last bar of one that has stopped.
    const toEnd = this.state.mode === 'feed' && (playhead ? this.pace != null && !!playhead.end : !!this.request?.feed?.open);
    const idx = from ?? (toEnd ? hi : playhead ? this.barFor(playhead, lo, hi) : lo);
    const feed = this.request?.feed ?? null;
    this.publish({
      status: 'ready', error: null, feedError: null, tapeError: null, lo, hi, timeline: this.timeline, coverage: this.coverage, feed,
      openAsOf: feed?.open ? utcMsToChartSec(feed.open.asOf * 1000, clockOf(this.context)) : null,
      stale: this.staleness(),
    });
    this.show(idx, true, from == null && playhead != null && !toEnd);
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

  /** How far the replay's own bars are wanted, and at what pace, for `feed`. */
  private reachOf(feed: ReplayFeed): TapeReach {
    return { end: this.prepare(feed).end, pace: this.pace, stopped: !feed.open };
  }

  private dropOwn(): void {
    this.own?.dispose();
    this.own = null;
  }

  /** `ReplayState.stale` as things stand. Records whose bars are on their way are not called behind, unless they were already, so no update blinks. */
  private staleness(): ReplayState['stale'] {
    const { request, own } = this;
    if (request?.stale) return 'records';
    if (!own?.bars.length) return null;
    if (own.behind) return 'prices';
    const ahead = !!request?.feed?.open && !!this.coverage?.past;
    return ahead && (!own.reading || this.state.stale === 'prices') ? 'prices' : null;
  }

  /** The bars to play and the basis they are on, or why there are none. */
  private pickTape(): ReplayTape | NoTape {
    const live: ReplayTape = { bars: this.liveTape(), priceTreatment: this.priceTreatment };
    if (this.state.mode === 'plain') return live;
    const request = this.request;
    if (!request || request.status !== 'ready' || !request.feed) {
      const failed = request?.status === 'error';
      return { status: failed ? 'error' : 'loading', error: failed ? 'feed' : null, feedError: failed ? request.error ?? null : null, tapeError: null };
    }
    // Not before the chart's own load has said what basis its bars are on, and whether they cover the
    // window: until then, what it holds may still be the last symbol's.
    if (this.liveSettled) {
      const prepared = this.prepare(request.feed);
      const { symbol, interval, chartTz } = this.context;
      if (this.pace == null && tapeCovers(live.bars, prepared, INTERVAL_SECONDS[interval] ?? 60)) {
        // Its own, once in, stays for when the chart loads its bars again (`liveCleared`).
        if (!this.own?.bars.length) this.dropOwn();
        return live;
      }
      const { start } = prepared;
      this.own ??= new OwnTape(
        this.loadTape, { symbol, interval, chartTz, start, priceTreatment: this.priceTreatment }, this.reachOf(request.feed), () => this.redraw(),
      );
    }
    if (this.own?.bars.length) return this.own;
    const problem = this.own?.problem ?? null;
    return { status: problem ? 'error' : 'loading', error: problem && 'bars', feedError: null, tapeError: problem };
  }

  /**
   * Nothing of the playhead stands: pause and blank the quote, readout,
   * timeline and date, with `patch`, in one publish, so no reader sees a
   * value from the bars, symbol or feed that were.
   */
  private blank(patch: Partial<ReplayState> = {}): void {
    this.halt();
    this.cancelSync();
    this.brackets.clear();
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
    const { basis: priceTreatment } = this;
    const feed = this.request?.feed;
    if (this.state.mode !== 'feed' || !feed) {
      this.model = null;
      this.coverage = null;
      return;
    }
    if (this.model?.tape === this.tape && this.model.priceTreatment === priceTreatment && this.model.prepared === this.prepare(feed)) return;
    const { symbol, chartTz } = this.context;
    this.model = layFeed(this.prepare(feed), this.tape, symbol, sessionCloseFor(symbol, chartTz), priceTreatment);
    this.coverage = coverageNote(this.model);
    this.timeline = timelineMarks(this.model);
  }

  private bounds(): { lo: number; hi: number } {
    if (this.model) return { lo: this.model.lo, hi: this.model.hi };
    return { lo: 0, hi: this.tape.length - 1 };
  }

  // ── The playhead ──

  /**
   * The symbol's daily closes, which an intraday bar's change is measured
   * from; null while they are read or could not be. The quote on screen is
   * measured again.
   */
  setDailyCloses(daily: DailyCloses | null): void {
    if (daily === this.daily) return;
    this.daily = daily;
    if (this.state.quote) this.publish({ quote: this.quoteOn(this.state.idx) });
  }

  private quoteOn(idx: number): ReplayQuote | null {
    const { tape, context: { symbol, interval, chartTz } } = this;
    if (isDailyInterval(interval)) return quoteAt(tape, idx, interval);
    const usable = this.daily?.symbol === symbol && !isRebuilt({ priceTreatment: this.basis }, { priceTreatment: this.daily.priceTreatment });
    const daily = usable ? this.daily : null;
    // Once per tape and set of closes, not per bar played.
    if (this.closes?.tape !== tape || this.closes.length !== tape.length || this.closes.daily !== daily) {
      this.closes = { tape, length: tape.length, daily, before: previousCloses(tape, symbol, chartTz, daily) };
    }
    return quoteAt(tape, idx, interval, this.closes.before);
  }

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
      this.playhead = { time, clock: clockOf(this.context), whole: isDailyInterval(interval) || (datedFeed && endsDate), end: idx >= hi };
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
    this.brackets.draw(this.model, idx);
    const model = this.model;
    this.publish({
      idx,
      time,
      readout: model ? readoutAt(model, idx) : null,
      stretch: model ? stretchAt(model, idx) : -1,
      quote: this.quoteOn(idx),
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

  /** The chart is going away: stop the clock and let go of its objects. */
  dispose(): void {
    this.halt();
    this.cancelSync();
    if (this.viewFrame) cancelAnimationFrame(this.viewFrame);
    this.viewFrame = 0;
    this.viewAsked = null;
    this.dropOwn();
    this.brackets.dispose();
  }
}
