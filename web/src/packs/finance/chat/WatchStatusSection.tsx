import type { ReactElement } from 'react';
import { useTranslation } from 'react-i18next';
import { Sparkline } from '@/components/charts/Sparkline';
import { useLocale } from '@/hooks/useLocale';
import { DASH, mediumTime } from '@/lib/format';
import { marketPhaseKey } from '@/lib/marketUtils';
import { moveTone, signedPercent } from '@/lib/priceMove';
import type { StatusSectionProps } from '@/packs/slots/chatStatus';
import { StatusSection } from '@/pages/ChatAgent/components/StatusSection';
import { quotePrice, useThreadQuoteLines, useThreadQuotes, type ThreadQuote } from './threadQuotesContext';

const TERTIARY = { color: 'var(--color-text-tertiary)' as const };

/** The streamed quote block, treated as opaque preformatted text: the first line
 *  is the backend's "As of …" header (muted caption), the rest are quote rows
 *  with tabular figures. No parsing — prices are never pulled out of it. */
function QuoteBlock({ content }: { content: string }): ReactElement {
  const newlineIdx = content.indexOf('\n');
  const header = newlineIdx === -1 ? content : content.slice(0, newlineIdx);
  const rows = newlineIdx === -1 ? '' : content.slice(newlineIdx + 1);
  return (
    <div className="mt-3">
      <div className="text-[0.6875rem]" style={TERTIARY}>
        {header}
      </div>
      {rows && (
        <div
          className="mt-1.5 whitespace-pre-wrap wrap-break-word tabular-nums text-xs leading-relaxed"
          style={{ color: 'var(--color-text-secondary)' }}
        >
          {rows}
        </div>
      )}
    </div>
  );
}

/** One watched ticker at its live price: today's line, the price and the
 *  day's move. The line is scaled to the day's own range, so a gap from the
 *  previous close (which the move states) does not flatten it. */
function WatchQuoteRow({ symbol, quote }: { symbol: string; quote: ThreadQuote | undefined }): ReactElement {
  const locale = useLocale();
  const tone = moveTone(quote?.pct);
  return (
    <li className="grid grid-cols-[minmax(0,1fr)_6rem_4.5rem_4rem] items-center gap-3 px-2 py-1.5">
      <span className="truncate text-xs font-semibold tabular-nums" style={{ color: 'var(--color-text-primary)' }}>{symbol}</span>
      <span className="h-6">
        {quote && quote.line.length > 1 && (
          <Sparkline values={quote.line} color={tone} width={96} height={24} stretch={false} fill dot strokeWidth={1.25} />
        )}
      </span>
      <span className="text-right text-xs tabular-nums" style={{ color: 'var(--color-text-primary)' }}>
        {quotePrice(quote, locale)}
      </span>
      <span className="text-right text-xs tabular-nums" style={{ color: tone }}>
        {quote?.pct != null ? signedPercent(quote.pct) : DASH}
      </span>
    </li>
  );
}

/**
 * The market watch in the Status panel: each watched ticker at its live
 * price, or the agent's own quote block until the market data has one. With
 * nothing watched it says so only when the panel has nothing else, wakeups
 * included, so it is the panel's empty state.
 */
export function WatchStatusSection({ status, hasOther }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const locale = useLocale();
  const marketWatch = status.contents?.watch ?? null;
  const symbols = marketWatch?.symbols ?? [];
  const quotes = useThreadQuotes();
  // The watch's rows draw each ticker's line.
  useThreadQuoteLines(symbols.length > 0);
  // Until a quote has a price, or where the market data has none, the agent's
  // own block is what there is: every watched symbol has an entry either way.
  // While only some have a price, the block stays under their rows for the rest.
  const priced = symbols.filter((symbol) => quotes.bySymbol[symbol]?.price != null);
  const quoted = priced.length > 0;
  const watchLive = symbols.some((symbol) => quotes.bySymbol[symbol]?.live);
  const wakeups = status.allWakeups;
  const items = wakeups?.items ?? [];
  const content = marketWatch?.content;
  const timestamp = marketWatch?.timestamp;

  // With only wakeups, the empty watch list would read as nothing watched.
  if (!(symbols.length > 0 || (!hasOther && (!wakeups || items.length === 0)))) return null;

  const updatedCaption =
    timestamp != null
      ? t('chatView:chat.marketWatch.panelUpdated', {
          time: mediumTime(timestamp * 1000, locale),
          defaultValue: 'Updated {{time}}',
        })
      : undefined;

  return (
    <StatusSection
      id="watch"
      title={t('chatView:chat.marketWatch.panelTitle', { defaultValue: 'Market watch' })}
      caption={quoted ? (watchLive ? t('chatView:chat.marketWatch.live') : t(marketPhaseKey(quotes.phase))) : updatedCaption}
    >
      {symbols.length === 0 ? (
        <p className="text-sm" style={TERTIARY}>
          {t('chatView:chat.marketWatch.panelEmpty', { defaultValue: 'No tickers are being watched.' })}
        </p>
      ) : quoted ? (
        <>
          <ul className="-mx-2">
            {symbols.map((symbol) => <WatchQuoteRow key={symbol} symbol={symbol} quote={quotes.bySymbol[symbol]} />)}
          </ul>
          {content && priced.length < symbols.length && <QuoteBlock content={content} />}
        </>
      ) : (
        <>
          <div className="flex flex-wrap gap-1.5">
            {symbols.map((symbol) => (
              <span
                key={symbol}
                className="inline-flex items-center rounded-md px-2 py-0.5 text-sm font-medium"
                style={{
                  background: 'var(--color-bg-subtle)',
                  color: 'var(--color-text-primary)',
                }}
              >
                {symbol}
              </span>
            ))}
          </div>
          {content ? (
            <QuoteBlock content={content} />
          ) : (
            <p className="mt-3 text-xs" style={TERTIARY}>
              {t('chatView:chat.marketWatch.panelWaiting', {
                defaultValue: 'Live prices appear here while the agent is working.',
              })}
            </p>
          )}
        </>
      )}
    </StatusSection>
  );
}
