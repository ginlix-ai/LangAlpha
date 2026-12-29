/**
 * The header as two thin strips instead of a block, for a host that keeps
 * its height for the chart. `LegendLead` is the ticker, price and session in
 * toolbar-sized type, meant to sit at the start of the chart's toolbar row;
 * `LegendStats` is the day's figures as one mono string, meant for the row
 * beneath. Both print the quote model StockHeader prints, so the numbers
 * cannot disagree between the two presentations.
 */

import React from 'react';
import { TickerLogo } from '@/components/TickerLogo';
import { useTranslation } from 'react-i18next';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { SymbolSwitcher } from './SymbolSwitcher';
import { ExtendedHoursPair } from './ExtendedHoursPair';
import { priceOrDash, quoteSourceText, type StockQuoteModel } from '../hooks/useStockQuoteModel';
import { headerStatus, useQuoteSourceLines, type QuoteSourceInputs } from '../hooks/useQuoteSourceLines';
import { headlineChange } from './legendLeadShape';
import { DASH, compactNumberFixed2, signedFixed2 } from '@/lib/format';
import { useChartReplayView } from '@/packs/finance/replay/chartReplayView';
import { useLocale } from '@/hooks/useLocale';
import type { StockSearchHit } from '@/lib/marketUtils';
import './StockLegendStrip.css';

/** What the session label's tooltip reads: the socket and the chart's own bars beside the quote. */
export type LegendSource = Omit<QuoteSourceInputs, 'symbol' | 'quote'>;

export interface LegendLeadProps {
  symbol: string;
  quote: StockQuoteModel;
  /** Makes the ticker a control: a pick lands here. */
  onSwitchSymbol?: (symbol: string, hit?: StockSearchHit) => void;
  /**
   * Name the company after the ticker. It is the first thing to give way: it
   * ellipsizes down to nothing before the quote loses a character, and the
   * chart's toolbar does not count it as room the lead needs.
   */
  showName?: boolean;
  /** With it, the session label opens the quote's, chart's and socket's provenance; without it, the quote source alone. */
  source?: LegendSource;
}

function SourceLines({ symbol, quote, source }: { symbol: string; quote: StockQuoteModel; source: LegendSource }): React.ReactElement {
  const lines = useQuoteSourceLines({ symbol, quote, ...source });
  return <>{lines.map((line) => <div key={line}>{line}</div>)}</>;
}

export function LegendLead({ symbol, quote: live, onSwitchSymbol, showName = false, source }: LegendLeadProps): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const replay = useChartReplayView();
  const q = replay ? replay.quote(live) : live;
  const { headline, places } = q;
  const fullName = [q.displayName, q.displaySecondaryName].filter(Boolean).join(' ');

  const { label, rest, dot } = headerStatus(t, q, source);
  // A replayed chart is at no session; what stands there is the time it is at.
  const status = replay ? (
    <span className="legend-lead-status legend-lead-status--replay">
      <span className="legend-lead-dot" />
      {replay.status}
    </span>
  ) : (
    <span
      className={`legend-lead-status legend-lead-status--${dot}`}
      title={source ? undefined : t('marketView:quote.source', { label: quoteSourceText(t, q) })}
      // A tab stop so the provenance opens by keyboard and by tap too.
      tabIndex={source ? 0 : undefined}
      data-no-drag={source ? '' : undefined}
    >
      <span className="legend-lead-dot" />
      {label}
      {rest && <span className="legend-lead-status-rest"> · {rest}</span>}
    </span>
  );

  // Three parts: the ticker holds its width, the name gives way first, and
  // the quote is cut at its end with an ellipsis once the name is gone. The
  // quote is inline content so the cut lands on a character, not a box.
  return (
    <span className="legend-lead" title={fullName}>
      <TickerLogo symbol={symbol} />
      {onSwitchSymbol ? (
        <SymbolSwitcher symbol={symbol} onPick={onSwitchSymbol} />
      ) : (
        <span className="legend-lead-symbol">{symbol}</span>
      )}
      <span className="legend-lead-tail">
        {showName && q.hasName && (
          <span className="legend-lead-name" title={[fullName, q.displayExchange].filter(Boolean).join(' · ')}>
            {fullName}
          </span>
        )}
        <span className="legend-lead-quote">
          <span className={`legend-lead-price ${headline.tone}`}>{priceOrDash(headline.price, places, locale)}</span>
          {headline.price != null && q.currency && <span className="legend-lead-currency">{q.currency}</span>}
          <span className={`legend-lead-change ${headline.tone}`}>{headlineChange(headline, places, locale)}</span>
          {q.ext && <ExtendedHoursPair ext={q.ext} places={places} iconSize={11} className="legend-lead-ext" />}
          {source && !replay ? (
            <TooltipProvider delayDuration={200}>
              <Tooltip>
                <TooltipTrigger asChild>{status}</TooltipTrigger>
                <TooltipContent side="bottom" align="start" className="legend-lead-source">
                  <SourceLines symbol={symbol} quote={q} source={source} />
                </TooltipContent>
              </Tooltip>
            </TooltipProvider>
          ) : status}
        </span>
      </span>
    </span>
  );
}

export interface LegendStatsProps {
  quote: StockQuoteModel;
  /** `full` adds what a wide host has room for: the 3-month average volume beside the session's, when known. */
  detail?: 'compact' | 'full';
}

export function LegendStats({ quote: live, detail = 'compact' }: LegendStatsProps): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const replay = useChartReplayView();
  const q = replay ? replay.quote(live) : live;
  const fmt = (n: number | null | undefined): string => priceOrDash(n, q.places, locale);
  const cells: Array<{ k: string; v: string; tone?: string; hint?: string }> = [
    { k: t('marketView:quote.open'), v: fmt(q.open), hint: detail === 'full' && !replay ? t('marketView:header.openHint') : undefined },
    { k: t('marketView:quote.high'), v: fmt(q.high) },
    { k: t('marketView:quote.low'), v: fmt(q.low) },
    // The candle ends at the regular close: in an extended session the live
    // price belongs to the lead, and C is the settled close the headline shows.
    { k: t('marketView:quote.close'), v: fmt(q.headline.price) },
    { k: t(q.volumeIsAverage ? 'marketView:quote.avgVolume3m' : 'marketView:quote.volume'), v: q.shownVolume != null ? compactNumberFixed2(q.shownVolume, locale) : DASH },
    ...(detail === 'full' && !q.volumeIsAverage && q.averageVolume != null
      ? [{ k: t('marketView:quote.avgVolume3m'), v: compactNumberFixed2(q.averageVolume, locale) }]
      : []),
    { k: t('marketView:quote.prevClose'), v: fmt(q.previousClose) },
    { k: t('marketView:quote.range52w'), v: q.fiftyTwoWeekLow != null && q.fiftyTwoWeekHigh != null ? `${fmt(q.fiftyTwoWeekLow)}–${fmt(q.fiftyTwoWeekHigh)}` : DASH },
    { k: t(q.ext ? 'marketView:quote.changeExt' : 'marketView:quote.change'), v: q.changePercent != null ? `${signedFixed2(q.changePercent, locale)}%` : DASH, tone: q.tone },
  ];
  return (
    <div className="legend-stats">
      {cells.map(({ k, v, tone, hint }) => (
        <span className="legend-stat" key={k} title={hint}>
          <span className="legend-stat-key">{k}</span>
          <span className={`legend-stat-value${tone ? ` ${tone}` : ''}`}>{v}</span>
        </span>
      ))}
    </div>
  );
}
