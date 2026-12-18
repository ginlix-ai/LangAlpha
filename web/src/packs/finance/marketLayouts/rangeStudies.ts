import { INTERVAL_SECONDS } from '@/lib/bars/chartConstants';
import { getExtendedHoursType, US_MARKET_TZ } from '@/lib/bars';
import { regularHoursForSymbol } from '@/lib/bars/exchanges';
import { shortSession } from './candleProfiles';
import { onUSTradeCalendar, onUTCTradeCalendar } from '@/lib/bars/marketSession';
import { utcMsToChartSec } from '@/lib/utils';
import type { ChartBar } from '@/lib/bars/marketProtocol';
import type { PriceBar } from './priceDisplay';

// Historical bars keep their identity across quote ticks. Reuse their venue clocks.
const clocks = new WeakMap<PriceBar, { zone: string; time: number; clock: number }>();
function localClock(bar: PriceBar, zone: string) {
  if (zone === 'UTC') return bar.time;
  const cached = clocks.get(bar);
  if (cached?.zone === zone && cached.time === bar.time) return cached.clock;
  const clock = utcMsToChartSec(bar.time * 1000, zone);
  clocks.set(bar, { zone, time: bar.time, clock });
  return clock;
}

export const usClock = (bar: PriceBar) => localClock(bar, US_MARKET_TZ);
export function usSessionAt(clock: number) {
  const phase = getExtendedHoursType(clock);
  return !phase && clock % 86400 >= 13 * 3600 && shortSession(clock) ? 'post' : phase;
}

export function sessions(bars: readonly PriceBar[], symbol: string, timezone: string) {
  const hours = onUTCTradeCalendar(symbol) ? [[0, 1440]] : regularHoursForSymbol(symbol);
  if (!hours) return [];
  const days = new Map<number, { start: number; end: number; offset: number; minutes: number; next: number; indices: number[] }>();
  const us = onUSTradeCalendar(symbol);
  const minutes = hours.reduce((sum, [open, close]) => sum + close - open, 0);
  let lastDate: number | undefined;
  bars.forEach((bar, i) => {
    const clock = localClock(bar, timezone);
    const date = Math.floor(clock / 86400);
    if (lastDate != null && lastDate !== date) {
      const prior = days.get(lastDate);
      if (prior) prior.next = i;
    }
    lastDate = date;
    const minute = Math.floor(clock / 60) - date * 1440;
    if (!hours.some(([open, close]) => minute >= open && minute < close)) return;
    if (us && minute >= 780 && shortSession(clock)) return;
    const previous = days.get(date);
    if (previous) {
      previous.end = i;
      previous.indices.push(i);
    }
    else days.set(date, { indices: [i], start: i, end: i, next: Infinity, offset: minute - hours[0][0],
      minutes: us && shortSession(clock) ? 210 : minutes });
  });
  return [...days.values()];
}

// Studies include warmup and backfill. Only the recent suffix is sent to the panel.
function panelEvents<T extends { start: number; end: number }>(events: T[], offset: number) {
  return events.filter(e => e.start >= offset).reverse().map(e => ({
    ...e, start: e.start - offset, end: e.end - offset,
  }));
}

export function openingStudy(bars: ChartBar[], symbol: string, timezone: string, minutes: number, panelOffset = 0, timeframe = '5min') {
  const step = INTERVAL_SECONDS[timeframe];
  const windowBars = minutes * 60 / step;
  const events = [];
  const points = new Map<number, { start: number; high?: number; low?: number; vwap?: number;
    previous?: { high: number; low: number; close: number } }>();
  const volumes: number[] = [];
  let previous;
  for (const { start, end, offset, indices, minutes: sessionMinutes } of sessions(bars, symbol, timezone)) {
    const first = bars[start];
    let high = -Infinity, low = Infinity, total = 0;
    let volume: number | null = 0;
    let range;
    for (const i of indices) {
      const bar = bars[i];
      high = Math.max(high, bar.high);
      low = Math.min(low, bar.low);
      if (bar.volume == null) volume = null;
      else if (volume != null) {
        volume += bar.volume;
        total += (bar.high + bar.low + bar.close) / 3 * bar.volume;
      }
      // A later bar confirms the opening window closed. Never fill missing slots.
      if (!offset && i === indices[windowBars - 1] && i + 1 < bars.length &&
          bar.time - first.time === minutes * 60 - step) {
        range = { high, low, volume };
      }
      points.set(bar.time, { start, high: range?.high, low: range?.low, previous,
        vwap: !offset && volume != null && volume > 0 ? total / volume : undefined });
    }
    const close = bars[end].close;
    // An opening window can be valid even if the rest of that session is missing.
    const complete = !offset && indices.length * step === sessionMinutes * 60 && end + 1 < bars.length;
    previous = complete ? { high, low, close } : undefined;
    if (!range) continue;
    const sum = volumes.reduce((a, b) => a + b, 0);
    events.push({ start, end, ...range, complete, priorSessions: volumes.length, relativeVolume: range.volume != null && sum > 0 ? range.volume * volumes.length / sum : null,
      value: first.open > 0 ? 100 * (close / first.open - 1) : null });
    if (range.volume != null) volumes.push(range.volume);
    if (volumes.length > 20) volumes.shift();
  }
  return { kind: 'opening-range' as const, points, events: panelEvents(events, panelOffset) };
}

export function squeezeStudy(bars: ChartBar[], panelOffset = 0) {
  const points = new Map<number, { high: number; low: number; compressed: boolean; release: boolean; momentum?: number }>();
  const events = [];
  const detrended: number[] = [];
  const n = 20;
  let start = -1;
  for (let i = n - 1; i < bars.length; i++) {
    // Scan the fixed window in place. A live quote changes the last bar often.
    let sum = 0, tr = 0, high = -Infinity, low = Infinity;
    const first = i - n + 1;
    for (let j = first; j <= i; j++) {
      const b = bars[j];
      const prior = bars[j - 1]?.close ?? b.open;
      sum += b.close;
      tr += Math.max(prior, b.high) - Math.min(prior, b.low);
      high = Math.max(high, b.high);
      low = Math.min(low, b.low);
    }
    const mean = sum / n;
    let variance = 0;
    for (let j = first; j <= i; j++) variance += (bars[j].close - mean) ** 2;
    const width = 2 * Math.sqrt(variance / n);
    const atr = tr / n;
    const compressed = width < 1.5 * atr;
    const release = !compressed && start >= 0;
    if (compressed && start < 0) start = i;
    if (release && i >= panelOffset) {
      const base = bars[i].close;
      events.push({ start: Math.max(start, panelOffset), length: i - start, end: i, returns: [5, 10, 20].map(d =>
        base > 0 && bars[i + d] ? 100 * (bars[i + d].close / base - 1) : null) });
    }
    if (release) start = -1;
    const midpoint = (high + low) / 2;
    detrended.push(bars[i].close - (midpoint + mean) / 2);
    // Endpoint of the least-squares line through the last 20 detrended closes.
    if (detrended.length > n) detrended.shift();
    const momentum = detrended.length === n ? detrended.reduce((sum, v, k) =>
      sum + v * (1 + 6 * (k - (n - 1) / 2) / (n + 1)), 0) / n : undefined;
    points.set(bars[i].time, { high: mean + width, low: mean - width, compressed, release, momentum });
  }
  return { kind: 'squeezes' as const, points, events: panelEvents(events, panelOffset) };
}

export type RangeStudy = ReturnType<typeof openingStudy | typeof squeezeStudy>;
