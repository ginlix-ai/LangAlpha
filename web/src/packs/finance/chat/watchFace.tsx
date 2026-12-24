/**
 * The market watch's chip face in the composer's tray: the tickers the agent
 * watches, at the thread's live quotes (`threadReadings`).
 */
import PulseDot from '@/components/ui/pulse-dot';
import { mediumTime } from '@/lib/format';
import { moveTone, signedPercent } from '@/lib/priceMove';
import { cn } from '@/lib/utils';
import { CHIP_BUTTON } from '@/pages/ChatAgent/components/chatView/chipStyle';
import type { TrayDensity } from '@/pages/ChatAgent/components/chatView/trayDensity';
import type { ChipFace, FaceContext } from '@/pages/ChatAgent/components/chatView/trayFaces';
import type { MarketWatchState } from '@/pages/ChatAgent/session/marketWatchEvents';
import { quotePrice, type ThreadQuote } from './threadQuotesContext';
import { MarkedTicker } from './watchChip';

const NO_QUOTES: Readonly<Record<string, ThreadQuote>> = {};

/** Up to this many watched tickers show their prices in the chip; more, and it names them. */
const WATCH_PRICED_MAX = 2;

/** Up to this many tickers show their direction in the tight chip; more are counted. */
const WATCH_MARKED_MAX = 3;

/**
 * The tickers the agent is live-stamping. The label is the polite live
 * region, not the button: a live region should not be the control itself.
 * Short of room, each ticker gives up its price, then its figure for a drawn
 * direction; the title keeps the line in full.
 */
export function watchFace(watch: MarketWatchState, density: TrayDensity, { t, locale, readings }: FaceContext): ChipFace {
  const quotes = readings.quotes ?? NO_QUOTES;
  const short = density !== 'full';
  const places = short ? 1 : 2;
  const updated = watch.timestamp
    ? t('chatView:chat.marketWatch.chipTitleUpdated', { time: mediumTime(watch.timestamp * 1000, locale) })
    : t('chatView:chat.marketWatch.chipTitle');
  const watching = t('chatView:chat.marketWatch.watching', { symbols: watch.symbols.join(', ') });
  const priced = watch.symbols.length <= WATCH_PRICED_MAX && watch.symbols.every((symbol) => quotes[symbol]?.price != null);
  const quoted = watch.symbols.some((symbol) => quotes[symbol]?.price != null);
  const line = watch.symbols.map((symbol) => {
    const quote = quotes[symbol];
    return [symbol, quotePrice(quote, locale), quote?.pct != null ? signedPercent(quote.pct) : null].filter(Boolean).join(' ');
  }).join(' · ');
  return {
    kind: 'button',
    className: CHIP_BUTTON,
    title: short && quoted ? `${updated}\n${line}` : updated,
    name: t('chatView:chat.marketWatch.chipAction'),
    content: (
      <>
        <PulseDot />
        {density === 'tight' ? (
          <span className="flex items-center gap-1.5">
            <span className="sr-only">{watching}</span>
            {watch.symbols.slice(0, WATCH_MARKED_MAX).map((symbol) => (
              <MarkedTicker key={symbol} symbol={symbol} quote={quotes[symbol]} />
            ))}
            {watch.symbols.length > WATCH_MARKED_MAX && (
              <span aria-hidden="true" className="tabular-nums">+{watch.symbols.length - WATCH_MARKED_MAX}</span>
            )}
          </span>
        ) : priced ? (
          // The prices tick, so they are not a live region; the name says what is watched.
          <span className="flex items-center gap-1.5 tabular-nums">
            <span className="sr-only">{watching}</span>
            {watch.symbols.map((symbol, i) => {
              const quote = quotes[symbol];
              return (
                <span key={symbol} aria-hidden="true" className="flex items-center gap-1">
                  {i > 0 && !short && <span style={{ color: 'var(--color-text-quaternary)' }}>·</span>}
                  <span className="font-medium" style={{ color: 'var(--color-text-secondary)' }}>{symbol}</span>
                  {!short && <span>{quotePrice(quote, locale)}</span>}
                  {quote.pct != null && <span style={{ color: moveTone(quote.pct, places) }}>{signedPercent(quote.pct, places)}</span>}
                </span>
              );
            })}
          </span>
        ) : (
          <span role="status" aria-live="polite" className={cn('tabular-nums', short && 'max-w-40 truncate')}>{watching}</span>
        )}
      </>
    ),
  };
}
