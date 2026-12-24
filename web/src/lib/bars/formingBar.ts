/**
 * Live forming-bar synthesis helpers.
 *
 * The chart's last bar (the "forming" bar of the current, not-yet-closed
 * bucket) must update lively between REST delta polls. These pure helpers do
 * that folding: `foldMinuteBar` folds a finer-grained live bar into a coarser
 * series' forming bucket; `applyQuoteToDailyBar` folds a live snapshot quote
 * into the head daily bar.
 *
 * Both are drift-tolerant by design — a REST delta poll replaces the forming
 * bar wholesale at least every ~60s, correcting any accumulation or alignment
 * error these introduce. All functions return a NEW array and never mutate.
 */
import type { ChartBar } from './marketProtocol';
import { isRebuilt, type SeriesBasis } from './seriesBasis';

/**
 * The subset of a snapshot quote row {@link applyQuoteToDailyBar} reads. Kept
 * local (rather than importing `QuoteRow` from `@/lib/quotes`) so the bars lib
 * stays decoupled from the quote layer — any structurally-compatible row works.
 */
export interface QuoteLike {
  price?: number | null;
  high?: number | null;
  low?: number | null;
  volume?: number | null;
}

/**
 * Fold one finer-grained bar (`minuteBar`, in chart-time seconds — same units
 * as ChartBar) into the forming bucket of a coarser `bars` series whose bucket
 * size is `intervalSec` seconds.
 *
 * - If `minuteBar.time` falls inside the last bar's bucket
 *   `[lastBar.time, lastBar.time + intervalSec)`, the last bar is updated:
 *   high=max, low=min, close=minuteBar.close, volume accumulates.
 * - If it falls at/after the bucket end, a new forming bar is opened anchored at
 *   `lastBar.time + k*intervalSec` (the aligned bucket start containing
 *   `minuteBar.time`), seeded with the minute bar's OHLCV.
 * - A minute bar strictly before the current bucket (late/out-of-order) is a
 *   no-op — only the head/forming bar is synthesized here.
 *
 * Volume accumulation drift is acceptable: the next REST poll (≤60s) replaces
 * the forming bar wholesale. Session gaps (HK lunch, overnight) can misalign the
 * arithmetic `k*intervalSec` rollover anchor; that too is corrected by the next
 * REST poll.
 *
 * Returns a new array; never mutates `bars`.
 */
export function foldMinuteBar(
  bars: ChartBar[],
  minuteBar: ChartBar,
  intervalSec: number,
): ChartBar[] {
  if (!bars?.length || !minuteBar || intervalSec <= 0) return bars;

  // A bar without a positive close is a zero-filled provider row, not a trade
  // (mirrors applyQuoteToDailyBar's guard) — folding it would wick the candle
  // to zero until the next REST reconcile.
  if (!(minuteBar.close > 0)) return bars;

  const lastBar = bars[bars.length - 1];
  const bucketStart = lastBar.time;
  const bucketEnd = bucketStart + intervalSec;

  // Late / out-of-order bar belonging to an already-closed bucket — ignore.
  if (minuteBar.time < bucketStart) return bars;

  if (minuteBar.time < bucketEnd) {
    // Inside the forming bucket — accumulate into the last bar. Non-positive
    // high/low are ignored for the same zero-fill reason as close above.
    const updated: ChartBar = {
      ...lastBar,
      high: minuteBar.high > 0 ? Math.max(lastBar.high, minuteBar.high) : lastBar.high,
      low: minuteBar.low > 0 ? Math.min(lastBar.low, minuteBar.low) : lastBar.low,
      close: minuteBar.close,
      volume: lastBar.volume == null || minuteBar.volume == null ? null : lastBar.volume + minuteBar.volume,
    };
    return [...bars.slice(0, -1), updated];
  }

  // At/after the bucket end — open a new forming bar at the aligned anchor.
  // Zeroed OHL fields fall back to the (positive) close.
  const k = Math.floor((minuteBar.time - bucketStart) / intervalSec);
  const newBar: ChartBar = {
    time: bucketStart + k * intervalSec,
    open: minuteBar.open > 0 ? minuteBar.open : minuteBar.close,
    high: minuteBar.high > 0 ? minuteBar.high : minuteBar.close,
    low: minuteBar.low > 0 ? minuteBar.low : minuteBar.close,
    close: minuteBar.close,
    volume: minuteBar.volume ?? null,
  };
  return [...bars, newBar];
}

interface IntradaySeed {
  bars: ChartBar[];
  basis: SeriesBasis;
  headChangedAt: number;
}

export interface LiveProjection {
  seed: IntradaySeed;
  bars: ChartBar[];
  tick: number;
}

// A REST correction replaces its own bucket. Keep every later bucket opened
// by the socket, even if a successful poll returned only older corrections.
export function projectIntraday(seed: IntradaySeed, previous: LiveProjection | undefined,
  tick: { timestamp: number; receivedAt?: number; barData: ChartBar } | undefined,
  intervalSec: number): LiveProjection | undefined {
  if (!seed.bars.length) return;
  const prev = previous && !isRebuilt(previous.seed.basis, seed.basis) ? previous : undefined;
  let bars = seed.bars;
  if (prev) {
    if (prev.seed.bars === bars && prev.seed.headChangedAt === seed.headChangedAt) {
      bars = prev.bars;
    } else {
      const head = bars.at(-1)!.time;
      let first = prev.bars.length;
      while (first && prev.bars[first - 1].time > head) first--;
      // An older correction can change the seed without covering its head.
      if (seed.headChangedAt === prev.seed.headChangedAt && prev.bars[first - 1]?.time === head) {
        bars = [...bars.slice(0, -1), ...prev.bars.slice(first - 1)];
      } else if (first < prev.bars.length) {
        bars = [...bars, ...prev.bars.slice(first)];
      }
    }
  }
  // Only reapply a tick on a replaced bucket if it arrived during the fetch.
  if (tick && (tick.receivedAt ?? tick.timestamp) > seed.headChangedAt &&
      (bars === seed.bars || !prev || tick.timestamp > prev.tick)) {
    bars = foldMinuteBar(bars, { ...tick.barData, time: Math.floor(tick.timestamp / 1000) }, intervalSec);
  }
  if (bars !== seed.bars) return { seed, bars, tick: Math.max(prev?.tick ?? 0, tick?.timestamp ?? 0) };
}

/**
 * Fold a live snapshot `quote` into the LAST daily bar of `bars`:
 * close=price, high=max(high, quote.high), low=min(low, quote.low),
 * volume=quote.volume when present.
 *
 * Update-only — never creates a new daily bar (bar creation stays REST-owned).
 * No-op (returns `bars` unchanged) when `bars` is empty or `quote` lacks a
 * usable price. Non-positive high/low/volume are ignored: pre-open snapshot
 * day-aggregates are zeroed, and folding a 0 low (or 0 day volume) into the
 * previous session's settled candle would destroy it. Price 0 marks a
 * quote-unavailable row, never a real trade.
 * Returns a new array; never mutates `bars`.
 */
export function applyQuoteToDailyBar(
  bars: ChartBar[],
  quote: QuoteLike | null | undefined,
): ChartBar[] {
  if (!bars?.length || quote?.price == null || quote.price <= 0) return bars;

  const lastBar = bars[bars.length - 1];
  const updated: ChartBar = {
    ...lastBar,
    close: quote.price,
    high: quote.high != null && quote.high > 0 ? Math.max(lastBar.high, quote.high) : lastBar.high,
    low: quote.low != null && quote.low > 0 ? Math.min(lastBar.low, quote.low) : lastBar.low,
    volume: quote.volume != null && quote.volume > 0 ? quote.volume : lastBar.volume,
  };
  return [...bars.slice(0, -1), updated];
}
