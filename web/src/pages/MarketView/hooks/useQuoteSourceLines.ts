/**
 * The quote's provenance as the lines a reader hovers for: where the quote
 * comes from and how current it is, the same for the chart's own bars, and
 * the socket. StockHeader and the legend lead both show them, so they are
 * worded once here.
 */

import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { chartFreshnessParts, venueTime } from '@/lib/bars/venueTime';
import { FRESHNESS_TONE, freshnessSpecText, resolveChartFreshness, resolveFreshnessBadge, type FreshnessState } from '@/lib/freshness';
import { marketViewFreshness } from '../utils/marketViewFreshness';
import type { Freshness } from '@/types/market';
import { quoteDotState, quotePhaseText, quoteSessionText, quoteSourceText, type QuoteStatus, type StockQuoteModel } from './useStockQuoteModel';
import type { ConnectionStatus, DataLevel } from './useMarketDataWS';

export interface BarFeed {
  symbol: string;
  interval: string;
  freshness?: Freshness | null;
  failed: boolean;
}

export interface QuoteSourceInputs {
  symbol: string;
  quote: StockQuoteModel;
  wsStatus: ConnectionStatus;
  wsHasData?: boolean;
  wsDataLevel?: DataLevel;
  /** Measured freshness of the chart's bars: a different surface, often a different provider, from the quote's. */
  chartFreshness?: Freshness | null;
  barFeeds?: BarFeed[];
}

type PartState = FreshnessState | 'failed';

/** Furthest behind first. */
const WORST: readonly PartState[] = ['failed', 'stale', 'incomplete', 'delayed', 'eod', 'live'];

export interface HeaderStatus {
  label: string;
  /** The side that is further ahead, when the quote and the chart differ.
   *  `label` names the side behind and stands alone where there is no room. */
  rest?: string;
  dot: QuoteStatus | 'realtime' | 'warning';
  quoteSession?: boolean;
}

// A different provider alone does not imply a different level of freshness.
// Ignore unknown measurements instead of turning a loading pane into a delay.
export function headerStatus(t: TFunction, q: StockQuoteModel,
  { barFeeds, chartFreshness }: Pick<QuoteSourceInputs, 'barFeeds' | 'chartFreshness'> = {}): HeaderStatus {
  const quote = q.status === 'live' ? 'live' : q.quoteBadge?.state;
  const charts = new Set<PartState>();
  let chart = resolveFreshnessBadge({ freshness: marketViewFreshness(chartFreshness) });
  if (chart) charts.add(chart.state);
  for (const feed of barFeeds ?? []) {
    if (feed.failed) {
      charts.add('failed');
      continue;
    }
    const spec = resolveFreshnessBadge({ freshness: marketViewFreshness(feed.freshness) });
    if (!spec) continue;
    charts.add(spec.state);
    if (!chart || (spec.minutes ?? 0) > (chart.minutes ?? 0)) chart = spec;
  }
  const states = new Set<PartState>(quote ? [quote, ...charts] : charts);
  const warning = states.has('failed') || states.has('stale') || states.has('incomplete');
  if (states.size > 1) {
    // Name each side, the one behind first. The chart speaks for its worst pane.
    const worst = WORST.find(s => charts.has(s)) ?? 'live';
    const chartPart = t(`marketView:header.chartState.${worst}`);
    const quotePart = quote && t(`marketView:header.quoteState.${quote}`);
    const [label, rest] = quote && WORST.indexOf(quote) <= WORST.indexOf(worst) ? [quotePart, chartPart] : [chartPart, quotePart];
    return { label: label || chartPart, rest: rest || undefined, dot: warning ? 'warning' : 'delayed' };
  }
  if (states.has('failed')) return { label: t('marketView:layouts.refreshFailed'), dot: 'warning' };
  // Never imply that an unmeasured quote is streaming just because bars are current.
  if (!quote && chart && (warning || !quotePhaseText(t, q))) {
    return chart.state === 'live'
      ? { label: t('marketView:header.statusChartLive'), dot: 'realtime' }
      : { label: freshnessSpecText(t, chart) ?? '', dot: warning ? 'warning' : 'delayed' };
  }
  return { label: quoteSessionText(t, q), dot: quoteDotState(q), quoteSession: true };
}

export function barFeedDetail(t: TFunction, feed: BarFeed, locale: string, now: number) {
  const value = marketViewFreshness(feed.freshness);
  const spec = resolveChartFreshness(value);
  const parts = chartFreshnessParts(t, value, feed.symbol, locale, now);
  const tone = feed.failed ? 'warning' : spec && FRESHNESS_TONE[spec.state];
  const state = feed.failed ? t('marketView:layouts.refreshFailed') : parts.state ?? (parts.lastBar ? null : t('marketView:header.quoteUnknownTier'));
  const line = [parts.source, state, parts.lastBar].filter(Boolean).join(' · ');
  return { tone, line };
}

/** Which `marketView:header.ws` phrase describes the socket. */
function wsStatusKey(status: ConnectionStatus, hasData: boolean, level: DataLevel): string {
  if (status === 'connected') {
    if (!hasData) return 'connectedNoData';
    return level === 'second' ? 'connectedSecond' : 'connectedMinute';
  }
  if (status === 'disabled') return 'unavailable';
  return status === 'reconnecting' ? 'reconnecting' : 'disconnected';
}

export function useQuoteSourceLines({
  symbol, quote: q, wsStatus, wsHasData = false, wsDataLevel = null, chartFreshness = null, barFeeds,
}: QuoteSourceInputs): string[] {
  const { t } = useTranslation();
  const locale = useLocale();
  // Which venue day is today decides whether a stamp carries its date.
  const now = useNow();

  // Two surfaces, measured independently: the quote and the chart routinely
  // come from different providers and disagree, which is the whole reason both
  // lines exist. With nothing to state we never fall back to "Realtime".
  const quoteLine = [
    quoteSourceText(t, q),
    q.status === 'live' ? t('marketView:quote.live') : freshnessSpecText(t, q.quoteBadge) ?? t('marketView:header.quoteUnknownTier'),
    venueTime(q.status === 'live' ? q.tickAt ?? q.asOf : q.asOf, symbol, locale, now),
  ].filter(Boolean).join(' · ');
  const chartParts = chartFreshness ? chartFreshnessParts(t, marketViewFreshness(chartFreshness), symbol, locale, now) : null;
  const chartLine = chartParts
    ? [chartParts.source, chartParts.state, chartParts.lastBar].filter(Boolean).join(' · ')
    : null;

  return [
    `${t('marketView:header.quote')}: ${quoteLine}`,
    ...(chartLine ? [`${t('marketView:header.chart')}: ${chartLine}`] : []),
    ...(barFeeds ?? []).map(feed => {
      const { line } = barFeedDetail(t, feed, locale, now);
      return `${feed.symbol} ${feed.interval}: ${line}`;
    }),
    t('marketView:header.ws.label', { status: t(`marketView:header.ws.${wsStatusKey(wsStatus, wsHasData, wsDataLevel)}`) }),
  ];
}
