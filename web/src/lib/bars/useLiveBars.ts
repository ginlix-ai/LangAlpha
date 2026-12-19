import { useCallback, useEffect, useEffectEvent, useLayoutEffect, useRef } from 'react';
import type { RefObject } from 'react';
import {
  nextBarsCursor,
  dedupeMergeByTime,
  fetchBarsDelta,
  shouldSkipPollWhileWsHealthy,
} from './chartDataLoaders';
import { IntradayUpdates, sameBar } from './intradayUpdates';
import { DELTA_POLL_CADENCE_MS, INTERVAL_SECONDS } from './chartConstants';
import type { ChartBar, LoaderMeta } from './marketProtocol';
import { basisOf, fillBasis, isRebuilt, type SeriesBasis } from './seriesBasis';
import type { Freshness } from '@/types/market';

/** Currency/watermark surfaced by a delta poll, forwarded to `onMeta`. */
export interface LiveBarsMeta {
  currency?: string;
  displayDecimals?: number;
  watermark?: number | null;
  marketPhase?: string | null;
  nextChangeAt?: number | null;
  freshness?: Freshness | null;
}

export interface UseLiveBarsOptions {
  /** Match the clock used for the initial history and backfill. */
  chartTz?: string;
  /** Whether the poll is armed. MarketChart: `effectiveChartMode === 'custom'`; ChartWidget: `true`. */
  enabled: boolean;
  /**
   * Component-owned full-bar array. The hook reads and writes `dataRef.current`
   * in place — it never clones or owns the storage. The component's initial
   * loader and WS fold effect write the same ref.
   */
  dataRef: RefObject<ChartBar[]>;
  /**
   * Wall-clock ms of the last applied WS tick, written by the component's fold
   * effect. The hook reads it to skip polls while a healthy WS feed drives the
   * forming bar.
   */
  lastWsTickRef: RefObject<number>;
  reconcileDaily?: (head: ChartBar, phase: string | null, started: number) => ChartBar;
  /**
   * Called only when the timeline actually moved — a new bar was appended or the
   * forming head's OHLCV was revised. `dataRef.current` is already updated to
   * `merged`. `headChanged` is true when the newest bar's OHLCV differs from the
   * prior newest bar (a head revision, or an append landing a different bar). The
   * component redraws (full `updateSeriesData` or a surgical head update).
   */
  onBars: (merged: ChartBar[], info: { headChanged: boolean }) => void;
  /**
   * Currency/decimals upgrade from a delta poll. Wire to
   * `useCurrencyDisplay`'s `onCurrencyMeta`.
   */
  onMeta?: (meta: LiveBarsMeta) => void;
  /**
   * Venue market phase (`overnight|pre|open|post|closed`) from the loader seed or a
   * delta poll — calendar-derived server-side. Fires only when a payload
   * carries one; drives closed-market presentation (price-line label,
   * header badge).
   */
  onPhase?: (phase: string) => void;
  /**
   * Measured freshness of the served series from the loader seed or a delta
   * poll — which provider filled these bars and how far behind they are.
   * Travels the same path as `onPhase`; drives the header's Chart tooltip line.
   * Null on a symbol or interval change: the last label measured another series.
   */
  onFreshness?: (freshness: Freshness | null) => void;
  /**
   * A poll found the series rebuilt server-side (a new revision or adjustment
   * basis), so the bars on screen and the ones it brought are on different
   * bases and must not be spliced. Reload the full history through the
   * initial loader; polls hold until its `seedMeta`, and a reload reported
   * through `loadFailed` is asked for again on the next tick.
   */
  onRebuilt: () => void;
}

export interface LiveBarsController {
  /** The first read can overlap the socket subscription. */
  beginLoad: (lastTick?: number) => void;
  applyTick: (tick: ChartBar) => ChartBar[];

  /**
   * Finish the initial load after assigning dataRef. Replay buffered ticks,
   * then publish any metadata and seed the cursor.
   */
  seedMeta: (meta: LoaderMeta | LiveBarsMeta | null | undefined) => void;
  /** A rebuild always needs another load. Also retry a failed minute
   * request on the next poll, but leave a genuine empty session alone. */
  loadFailed: (reason?: 'error' | 'empty') => void;
}

/**
 * Shared live-bars delta-poll controller for the lightweight-charts panels.
 *
 * Every interval polls on a tiered cadence (DELTA_POLL_CADENCE_MS); each poll
 * re-serves the current forming head bar (the server returns it even when its
 * ts == the watermark while the market is open), so the last candle stays live
 * even without a WS feed. While WS drives the forming bar (1min + fold
 * intervals) the poll skips — except the periodic ≤60s reconcile
 * (shouldSkipPollWhileWsHealthy), the authoritative correction for fold volume
 * drift, buckets missed during a tab suspend or a socket reconnect,
 * server-side revisions, and MA/RSI.
 *
 * The hook owns the `watermark` + `lastReconcile` cursors and resets the
 * watermark when the symbol/interval changes; the component owns bar storage
 * (`dataRef`) and the WS tick clock (`lastWsTickRef`).
 */
export function useLiveBars(
  symbol: string,
  interval: string,
  { enabled, chartTz, dataRef, lastWsTickRef, onBars, reconcileDaily, onMeta, onPhase, onFreshness, onRebuilt }: UseLiveBarsOptions,
): LiveBarsController {
  // Backend epoch-ms high-water mark for delta polls (`after=`).
  const watermarkRef = useRef<number | null>(null);
  // Wall-clock ms of the last delta poll that actually ran (authoritative REST
  // sync) — drives the periodic reconcile through the WS-healthy skip.
  const lastReconcileRef = useRef(0);
  // Epoch ms of the venue's next phase boundary (server calendar). A one-shot
  // timer polls right past it so presentation flips at the bell, not on the
  // next cadence tick. The arm closure lives on a ref because seedMeta (called
  // from the loader, outside the poll effect) must be able to re-arm it.
  const nextChangeAtRef = useRef<number | null>(null);
  const armBoundaryRef = useRef<(() => void) | null>(null);

  // Symbol/interval as of the last commit, for the post-await staleness
  // re-check (see the poll body).
  const liveSymbol = useEffectEvent(() => symbol);
  const liveInterval = useEffectEvent(() => interval);

  const reconcile = useEffectEvent((head: ChartBar, phase: string | null, started: number) =>
    reconcileDaily?.(head, phase, started) ?? head);
  const emitBars = useEffectEvent(onBars);
  // seedMeta also publishes these from outside the poll effect.
  const callbacks = useRef({ onMeta, onPhase, onFreshness });
  useLayoutEffect(() => {
    callbacks.current = { onMeta, onPhase, onFreshness };
  }, [onMeta, onPhase, onFreshness]);
  const emitRebuilt = useEffectEvent(onRebuilt);
  // The basis the bars on screen were served on, and the one a poll found the
  // series rebuilt to while the component reloads; polls hold while it is set.
  const basisRef = useRef<SeriesBasis>({});
  const rebuiltToRef = useRef<SeriesBasis | null>(null);
  // The basis the last reload was sent for, kept until a poll agrees with the
  // screen again.
  const reloadedForRef = useRef<SeriesBasis | null>(null);
  // That reload came back without bars; the next tick sends it again.
  const reloadFailedRef = useRef(false);

  // Reset the delta cursor when the symbol/interval changes — independent of
  // `enabled` so a chart-mode toggle neither strands nor resets it. The initial
  // loader re-seeds via `seedMeta` after its fetch, which always lands
  // post-await (after this synchronous reset).
  useEffect(() => {
    watermarkRef.current = null;
    nextChangeAtRef.current = null;
    basisRef.current = {};
    rebuiltToRef.current = null;
    reloadedForRef.current = null;
    reloadFailedRef.current = false;
    callbacks.current.onFreshness?.(null);
  }, [symbol, interval]);

  const loadId = useRef(0);
  const intraday = useRef<IntradayUpdates | null>(null);
  const refresh = useRef<(() => void) | null>(null);
  const beginLoad = useCallback((lastTick?: number) => {
    // A history retry can replace even a daily series during a poll.
    loadId.current++;
    reloadFailedRef.current = false;
    watermarkRef.current = null;
    intraday.current = interval === '1day' ? null : new IntradayUpdates(INTERVAL_SECONDS[interval], lastTick);
    intraday.current?.begin();
    lastWsTickRef.current = 0;
  }, [interval, lastWsTickRef]);

  const applyTick = useCallback((tick: ChartBar) => {
    const current = dataRef.current;
    const next = intraday.current?.accept(current, tick) ?? current;
    if (next !== current) {
      lastWsTickRef.current = Date.now();
      dataRef.current = next;
      if (next.at(-1)!.time - current.at(-1)!.time > INTERVAL_SECONDS[interval]) refresh.current?.();
    }
    return next;
  }, [interval, dataRef, lastWsTickRef]);

  const seedMeta = useCallback((meta: LoaderMeta | LiveBarsMeta | null | undefined) => {
    if (intraday.current) {
      const bars = dataRef.current;
      dataRef.current = intraday.current.seed(bars);
      if (dataRef.current !== bars) lastWsTickRef.current = Date.now();
    }
    if (!meta) return;
    if (meta.watermark != null) watermarkRef.current = meta.watermark;
    // The basis is what the bars on screen were loaded on, so the load's own
    // word wins; the basis a poll saw only fills what the load does not say
    // (the legacy route omits a revision the cached series never recorded).
    const seeded = basisOf(meta);
    basisRef.current = rebuiltToRef.current ? fillBasis(seeded, rebuiltToRef.current) : seeded;
    rebuiltToRef.current = null;
    reloadFailedRef.current = false;
    callbacks.current.onMeta?.({
      currency: meta.currency,
      displayDecimals: meta.displayDecimals,
      watermark: meta.watermark,
    });
    if (meta.marketPhase) callbacks.current.onPhase?.(meta.marketPhase);
    if (meta.freshness) callbacks.current.onFreshness?.(meta.freshness);
    if (meta.nextChangeAt != null) {
      nextChangeAtRef.current = meta.nextChangeAt;
      armBoundaryRef.current?.();
    }
  }, [dataRef, lastWsTickRef]);

  const loadFailed = useCallback((reason: 'error' | 'empty' = 'empty') => {
    intraday.current = null;
    reloadFailedRef.current = !!rebuiltToRef.current || (interval === '1min' && reason === 'error');
  }, [interval]);

  // Whether the poll was switched off since it last ran (a replay, a chart
  // mode), so switching it back on catches up at once.
  const wasOffRef = useRef(false);
  useEffect(() => {
    if (!enabled) {
      wasOffRef.current = true;
      return;
    }
    const resumed = wasOffRef.current;
    wasOffRef.current = false;
    let aborted = false;

    let pending = false;
    const poll = async () => {
      if (aborted || pending) return;
      // A socket tick cannot repair an empty chart. Run the initial loader
      // again so it also seeds indicators, the cursor and history paging.
      if (reloadFailedRef.current) {
        reloadFailedRef.current = false;
        emitRebuilt();
        return;
      }
      if (rebuiltToRef.current) return;
      const now = Date.now();
      // Skip while WS drives the forming bar — except the periodic reconcile
      // (WS_RECONCILE_POLL_MS), which always gets through as the authoritative
      // correction.
      if (shouldSkipPollWhileWsHealthy(lastWsTickRef.current, lastReconcileRef.current, now)) return;
      // The initial loader owns first render; the poll never seeds from an
      // empty series. Bail BEFORE stamping the reconcile so a skipped tick
      // doesn't consume its budget.
      if (dataRef.current.length === 0) return;
      lastReconcileRef.current = now;

      const requestLoad = loadId.current;
      const feed = intraday.current;
      pending = true;
      feed?.begin();
      const sym = liveSymbol();
      const iv = liveInterval();
      try {
        // Delta-poll: records newer than the stored watermark (server-side
        // `after=`) PLUS the re-served forming head bar, falling back to a full
        // re-fetch when the protocol endpoint is absent. Merged by bar time.
        const started = Date.now();
        const delta = await fetchBarsDelta(sym, iv, watermarkRef.current, { chartTz });
        if (aborted || loadId.current !== requestLoad || intraday.current !== feed) return;
        // Post-await staleness (belt and braces): the effect re-runs on
        // symbol/interval change (deps) which aborts in-flight polls via the
        // cleanup, AND we re-check the live values here to drop a response that
        // resolved in the window between the render committing a new
        // symbol/interval and that cleanup running.
        if (liveSymbol() !== sym || liveInterval() !== iv) return;

        // A rebuilt series answers `after=` with its new tail only; merged, it
        // would sit next to history on the old basis and corrupt returns and
        // indicators. Hand it to a full reload instead.
        const { basis: served, watermark, rebuilt } = nextBarsCursor(iv, {
          basis: basisRef.current, watermark: watermarkRef.current,
        }, delta.meta);
        if (rebuilt) {
          // A reload for this very basis came back on another: the loader and
          // the poll read different series. Reloading again would loop and
          // merging would mix the two, so the polls hold until either moves.
          if (reloadedForRef.current && !isRebuilt(reloadedForRef.current, served)) return;
          rebuiltToRef.current = served;
          reloadedForRef.current = served;
          watermarkRef.current = null;
          emitRebuilt();
          return;
        }
        reloadedForRef.current = null;
        basisRef.current = served;
        watermarkRef.current = watermark;
        if (delta.meta.currency) {
          callbacks.current.onMeta?.({
            currency: delta.meta.currency,
            displayDecimals: delta.meta.displayDecimals,
            watermark: delta.meta.watermark,
          });
        }
        if (delta.meta.marketPhase) callbacks.current.onPhase?.(delta.meta.marketPhase);
        if (delta.meta.freshness) callbacks.current.onFreshness?.(delta.meta.freshness);
        if (delta.meta.nextChangeAt != null) {
          nextChangeAtRef.current = delta.meta.nextChangeAt;
          armBoundaryRef.current?.();
        }

        const bars = delta.bars;
        if (bars.length === 0) return;

        const current = dataRef.current;
        const prevLast = current.at(-1);
        if (!prevLast) return;
        const newer = feed ? feed.corrections(current, bars, delta.meta.cached) : bars.filter(b => b.time >= prevLast.time);
        if (!newer.length) return;
        if (iv === '1day') {
          newer[newer.length - 1] = reconcile(newer.at(-1)!, delta.meta.marketPhase ?? null, started);
        }
        if (newer.length === 1 && sameBar(prevLast, newer[0])) return;
        const { merged } = dedupeMergeByTime(current, newer);
        const headChanged = !sameBar(prevLast, merged.at(-1)!);
        dataRef.current = merged;
        emitBars(merged, { headChanged });
      } catch (err) {
        const e = err as { name?: string };
        if (aborted || e?.name === 'AbortError' || e?.name === 'CanceledError') return;
        lastReconcileRef.current = 0;
        console.debug('[useLiveBars] delta poll failed:', err);
      } finally {
        pending = false;
        if (!aborted) feed?.end();
      }
    };

    // Tiered cadence: 1min→15s, 5min–4hour→30s, 1day→60s.
    const pollMs = DELTA_POLL_CADENCE_MS[interval] ?? 30000;
    const timer = setInterval(poll, pollMs);

    // One-shot poll just past the venue's next phase boundary, so the phase
    // (and everything derived from it) flips at the bell instead of lagging a
    // cadence tick. Bypasses the WS-healthy skip like the visibility handler.
    let boundaryTimer: ReturnType<typeof setTimeout> | null = null;
    const armBoundary = () => {
      if (boundaryTimer != null) clearTimeout(boundaryTimer);
      boundaryTimer = null;
      const at = nextChangeAtRef.current;
      if (at == null) return;
      const delay = at - Date.now() + 1_000; // land 1s past the boundary
      // Stale boundary → the cadence covers it. Far boundary (>36h, e.g. over
      // a weekend) → don't hold a long timer; a later poll re-arms anyway.
      if (delay <= 0 || delay > 36 * 3_600_000) return;
      boundaryTimer = setTimeout(() => {
        lastReconcileRef.current = 0;
        poll();
      }, delay);
    };
    armBoundaryRef.current = armBoundary;
    armBoundary();

    // A tab returning from suspension polls immediately: WS resumes ticking
    // right away (masking the hole from the skip check), and waiting out the
    // reconcile window would leave missed buckets on screen for up to a minute.
    const refreshNow = () => {
      lastReconcileRef.current = 0;
      poll();
    };
    const onVisibility = () => {
      if (document.visibilityState === 'visible') refreshNow();
    };
    refresh.current = refreshNow;
    document.addEventListener('visibilitychange', onVisibility);
    // Back on after a pause: the bars on screen are as old as the pause.
    if (resumed) refreshNow();

    return () => {
      aborted = true;
      if (pending) intraday.current?.end();
      refresh.current = null;
      clearInterval(timer);
      if (boundaryTimer != null) clearTimeout(boundaryTimer);
      armBoundaryRef.current = null;
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, [symbol, interval, enabled, chartTz, dataRef, lastWsTickRef]);

  return { seedMeta, loadFailed, beginLoad, applyTick };
}
