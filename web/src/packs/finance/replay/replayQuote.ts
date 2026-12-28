import type { StockQuoteModel } from '@/pages/MarketView/hooks/useStockQuoteModel';
import type { ReplayQuote } from './replayModel';

const toneOf = (n: number | null): StockQuoteModel['tone'] => (n == null || n === 0 ? '' : n > 0 ? 'positive' : 'negative');

/**
 * The live quote, as of the bar the playhead is on: that bar's figures against
 * the close of the session before. With no bar (the replay's bars are still loading, or
 * failed) every figure is blank, never the live one.
 */
export function quoteAsOf(live: StockQuoteModel, at: ReplayQuote | null): StockQuoteModel {
  const bar = at?.bar ?? null;
  const prevClose = at?.prevClose ?? null;
  const price = bar?.close ?? null;
  const change = bar && prevClose != null ? bar.close - prevClose : null;
  const pct = change != null && prevClose ? (change / prevClose) * 100 : null;
  const tone = toneOf(change);
  const volume = bar?.volume ?? null;
  return {
    ...live,
    price,
    change,
    changePercent: pct,
    tone,
    headline: { price, change, pct, tone },
    status: 'closed',
    phase: null,
    tickAt: null,
    previousClose: prevClose,
    open: bar?.open ?? null,
    high: bar?.high ?? null,
    low: bar?.low ?? null,
    fiftyTwoWeekHigh: at?.high52 ?? null,
    fiftyTwoWeekLow: at?.low52 ?? null,
    averageVolume: null,
    volume,
    shownVolume: volume,
    volumeIsAverage: false,
    quoteBadge: null,
    quoteIsFresh: false,
    asOf: null,
    ext: null,
  };
}

/**
 * What a baseline chart measures from under a replay: the close of the session
 * before the playhead's, as the replayed header's change is; where the bars
 * reach back no session, the open of the first (`firstOpen`). Null with no bar, never the
 * live quote's close, which may be a world away from the price at a past bar.
 */
export function replayBaseline(at: ReplayQuote | null, firstOpen: number | undefined): number | null {
  if (!at) return null;
  return at.prevClose ?? firstOpen ?? null;
}
