import type { ChartBar } from '@/lib/bars/marketProtocol';

type Bar = Pick<ChartBar, 'close' | 'volume'>;
const change = (base: number, close: number) => 100 * (close / base - 1);

export function bigMoves(bars: readonly Bar[]) {
  const moves = [];
  for (let i = Math.max(1, bars.length - 252); i < bars.length; i++) {
    const previous = bars[i - 1].close;
    if (previous <= 0) continue;
    const value = change(previous, bars[i].close);
    if (Number.isFinite(value) && value !== 0) moves.push({ start: i, end: i, value });
  }
  return moves.sort((a, b) => Math.abs(b.value) - Math.abs(a.value) || b.start - a.start)
    .slice(0, 5).map(move => {
      const i = move.start;
      const { close, volume } = bars[i];
      const prior = bars.slice(Math.max(0, i - 20), i);
      const total = prior.reduce((sum, bar) => sum + (bar.volume ?? NaN), 0);
      return { ...move,
        relativeVolume: volume != null && prior.length === 20 && total > 0 ? volume * 20 / total : null,
        following: close > 0 && bars[i + 5] ? change(close, bars[i + 5].close) : null };
    });
}

// A return to the previous high ends an episode. A later equal high
// starts a fresh clock, so flat sessions don't inflate the decline.
export function drawdowns(bars: readonly Pick<Bar, 'close'>[]) {
  const episodes = [];
  let start = 0, trough = 0;
  for (let i = 1; i < bars.length; i++) {
    const peak = bars[start].close;
    const close = bars[i].close;
    const recovered = close >= peak;
    if (close < bars[trough].close) trough = i;
    if (!recovered && i < bars.length - 1) continue;
    if (peak > 0 && trough > start) {
      episodes.push({ start, trough, end: i, recovered, value: change(peak, bars[trough].close) });
    }
    start = trough = i;
  }
  return episodes;
}

// Keep the full set for selected episodes even after they leave the top five.
export function rankedDrawdowns(episodes: ReturnType<typeof drawdowns>) {
  return [...episodes].sort((a, b) => Number(a.recovered) - Number(b.recovered) || a.value - b.value).slice(0, 5);
}
