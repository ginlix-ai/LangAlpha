import React from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { X } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import {
  PerformanceBarChart,
  AnalystRatingsChart,
  QuarterlyRevenueChart,
  MarginsChart,
  EarningsSurpriseChart,
  CashFlowChart,
  RevenueBreakdownChart,
} from '@/packs/finance/chat/CompanyCharts';
import { TickerLogo } from '@/components/TickerLogo';
import { formatMoney } from '@/lib/bars';
import { chatTime, compactNumberFixed2, fixed2, signedFixed2 } from '@/lib/format';
import { useNow } from '@/hooks/useNow';
import { deriveOverviewQuote, type CompanyOverviewArtifact } from '@/lib/quotes/overview';
import type { StockQuoteModel } from '../hooks/useStockQuoteModel';
import './CompanyOverviewPanel.css';

const GREEN = 'var(--color-profit)';
const RED = 'var(--color-loss)';
const TEXT_COLOR = 'var(--color-text-secondary)';
const NAME_CLIP: React.CSSProperties = { minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' };
const STAT_GRID: React.CSSProperties = { display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '0 16px' };

interface QuoteStatProps {
  label: string;
  value: string;
  /** Two prices, which half a narrow panel would break over lines. */
  wide?: boolean;
}

interface QuoteSummaryProps {
  data: CompanyOverviewArtifact;
  symbol: string;
  live: StockQuoteModel;
}

interface CompanyOverviewPanelProps {
  symbol: string;
  onClose: () => void;
  /** The quote the header prints, so the two never disagree on a price. */
  quote: StockQuoteModel;
  data: CompanyOverviewArtifact | null;
  loading: boolean;
}

function QuoteStat({ label, value, wide = false }: QuoteStatProps) {
  return (
    <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, padding: '2px 0', gridColumn: wide ? '1 / -1' : undefined }}>
      <span style={{ fontSize: '0.75rem', color: TEXT_COLOR, opacity: 0.7 }}>{label}</span>
      <span style={{ fontSize: '0.75rem', color: 'var(--color-text-primary)' }}>{value}</span>
    </div>
  );
}

const FUNDAMENTAL_KEYS = [
  'performance', 'analystRatings', 'quarterlyFundamentals', 'earningsSurprises',
  'cashFlow', 'revenueByProduct', 'revenueByGeo',
] as const;

function hasFundamentals(data: CompanyOverviewArtifact): boolean {
  return FUNDAMENTAL_KEYS.some((key) => {
    const value = data[key];
    if (value == null) return false;
    if (Array.isArray(value)) return value.length > 0;
    return typeof value !== 'object' || Object.keys(value as object).length > 0;
  });
}

/**
 * The price and the session's figures come from the live quote. The overview is
 * cached for minutes and never polled, so what only it carries (the year's
 * range, the valuation, every chart below) stands under the time it was read.
 * Without a live price the overview's own figures fill in, under that time too.
 */
function QuoteSummary({ data, symbol, live }: QuoteSummaryProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { quote } = data;
  const priced = live.headline.price != null;
  const readAt = data.asOfTs != null && (
    <div className="company-overview-as-of">
      {t('marketView:overview.asOf', { time: chatTime(data.asOfTs, locale, now) })}
    </div>
  );
  if (!quote && !priced) return readAt;

  const read = deriveOverviewQuote(data, symbol);
  const { dualName } = read;
  const session = priced
    ? {
        price: live.headline.price, change: live.headline.change, pct: live.headline.pct,
        open: live.open, previousClose: live.previousClose, low: live.low, high: live.high, volume: live.volume,
        currency: live.currency, places: live.places,
      }
    : {
        price: read.displayPrice, change: read.displayChange, pct: read.displayChangePct,
        open: quote?.open, previousClose: quote?.previousClose, low: quote?.dayLow, high: quote?.dayHigh, volume: quote?.volume,
        currency: read.currency, places: read.places,
      };
  const { currency, places } = session;
  const money = (n: number): string => formatMoney(n, currency, locale);
  const quoteMoney = (n: number | null): string => formatMoney(n, currency, locale, { upTo: places });

  return (
    <div style={{ marginBottom: 16 }}>
      {/* Two long names can outrun the panel, so both shrink to an ellipsis and
          the ticker, the shortest and most useful of the three, never does. */}
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginBottom: 8, minWidth: 0 }}>
        <TickerLogo symbol={symbol} className="self-center [--ticker-logo-size:22px]" />
        <span title={dualName.primary} style={{ ...NAME_CLIP, fontSize: '1.125rem', fontWeight: 700, color: 'var(--color-text-primary)' }}>
          {dualName.primary}
        </span>
        {dualName.secondary && (
          <span title={dualName.secondary} style={{ ...NAME_CLIP, fontSize: '0.8125rem', color: TEXT_COLOR }}>{dualName.secondary}</span>
        )}
        {dualName.named && <span style={{ flexShrink: 0, fontSize: '0.8125rem', color: TEXT_COLOR }}>{symbol}</span>}
      </div>
      {!priced && readAt}
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginBottom: 10 }}>
        <span style={{ fontSize: '1.375rem', fontWeight: 700, color: 'var(--color-text-primary)' }}>
          {quoteMoney(session.price)}
        </span>
        {session.change != null && (
          <span style={{ fontSize: '0.8125rem', color: session.change >= 0 ? GREEN : RED }}>
            {formatMoney(session.change, currency, locale, { signed: true, upTo: places })}
            {session.pct != null && ` (${signedFixed2(session.pct, locale)}%)`}
          </span>
        )}
      </div>
      <div style={STAT_GRID}>
        {session.open != null && <QuoteStat label={t('toolArtifact:open')} value={quoteMoney(session.open)} />}
        {session.previousClose != null && <QuoteStat label={t('toolArtifact:prevClose')} value={quoteMoney(session.previousClose)} />}
        {session.low != null && session.high != null && (
          <QuoteStat wide label={t('toolArtifact:dayRange')} value={`${quoteMoney(session.low)} - ${quoteMoney(session.high)}`} />
        )}
        {session.volume != null && <QuoteStat label={t('toolArtifact:volume')} value={compactNumberFixed2(session.volume, locale)} />}
      </div>
      {priced && readAt}
      {quote && (
        <div style={STAT_GRID}>
          {quote.yearLow != null && quote.yearHigh != null && (
            <QuoteStat wide label={t('toolArtifact:52wRange')} value={`${quoteMoney(quote.yearLow)} - ${quoteMoney(quote.yearHigh)}`} />
          )}
          {quote.marketCap != null && <QuoteStat label={t('toolArtifact:marketCap')} value={formatMoney(quote.marketCap, currency, locale, { compact: true })} />}
          {quote.pe != null && <QuoteStat label={t('toolArtifact:peRatio')} value={fixed2(quote.pe, locale)} />}
          {quote.eps != null && <QuoteStat label={t('toolArtifact:eps')} value={money(quote.eps)} />}
        </div>
      )}
    </div>
  );
}

export default function CompanyOverviewPanel({ symbol, onClose, quote, data, loading }: CompanyOverviewPanelProps) {
  const { t } = useTranslation();
  const shownSymbol = data?.symbol || symbol;
  // Revenue, earnings and cash flow are in the issuer's reporting currency.
  const { isIndex, statementCurrency, earningsCurrency } = deriveOverviewQuote(data ?? {}, shownSymbol);
  // A payload with nothing to draw is as empty as no payload; an index still
  // says why its fundamentals are missing.
  const empty = !data || (!isIndex && !data.quote && !hasFundamentals(data));
  const error = empty && !loading ? t('marketView:overview.noData') : null;

  return (
    <div className="company-overview-panel">
      <div className="company-overview-header">
        <h3>{t('marketView:companyOverview')}</h3>
        <button className="company-overview-close" onClick={onClose} aria-label={t('common.close')}>
          <X size={16} />
        </button>
      </div>

      {loading && (
        <div className="company-overview-loading">
          <span aria-hidden="true" className="shrink-0">
            <Loader size={16} className="text-current" />
          </span>
          {t('common.loading')}
        </div>
      )}

      {error && !loading && (
        <div className="company-overview-error">{error}</div>
      )}

      {data && !empty && !loading && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 20 }}>
          <QuoteSummary data={data} symbol={shownSymbol} live={quote} />
          {isIndex && <div className="company-overview-note">{t('marketView:overview.indexNoFundamentals')}</div>}
          <PerformanceBarChart performance={data.performance} />
          <AnalystRatingsChart ratings={data.analystRatings} />
          <QuarterlyRevenueChart data={data.quarterlyFundamentals} currency={statementCurrency} />
          <MarginsChart data={data.quarterlyFundamentals} />
          <EarningsSurpriseChart data={data.earningsSurprises} currency={earningsCurrency} />
          <CashFlowChart data={data.cashFlow} currency={statementCurrency} />
          <RevenueBreakdownChart revenueByProduct={data.revenueByProduct} revenueByGeo={data.revenueByGeo} currency={statementCurrency} />
        </div>
      )}
    </div>
  );
}
