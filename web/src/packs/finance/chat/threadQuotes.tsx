/**
 * Prices for the tickers a thread follows: the ones it watches and the ones an
 * armed price wakeup waits on. Read from the app's shared quote cache,
 * streamed over the market-data socket where the feed carries the symbol and
 * polled where it does not, the way the menu bar's panel reads its own. So the
 * rows tick while the chat is in front and the page on screen, whether or not
 * the agent is working, where the agent's own watch block only arrives during
 * a turn while a venue is open. Read through `threadQuotesContext`, and by
 * the base surfaces through the thread's readings (`threadReadings`).
 */
import { useCallback, useMemo, useState, type ComponentType, type ReactNode } from 'react';
import { usePageVisible } from '@/hooks/usePageVisible';
import { quoteCurrency } from '@/lib/bars';
import type { QuoteRef } from '@/lib/desktop';
import { marketPhase } from '@/lib/marketUtils';
import { LiveQuotesProvider } from '@/lib/quotes/liveQuotes';
import { useMarketStatus } from '@/lib/quotes/useMarketStatus';
import { useQuoteTiles } from '@/lib/quotes/useQuoteTiles';
import type { ThreadProviderProps, ThreadReadingsProps } from '@/packs/slots/chatView';
import { threadReadingsProvider, type ThreadReadings } from '@/pages/ChatAgent/components/chatView/threadReadings';
import type { TrayContents } from '@/pages/ChatAgent/components/chatView/useTrayContents';
import { armedPrice } from '../wakeups/words';
import { lastTrade, QuoteLinesContext, THREAD_READINGS, ThreadQuotesContext, type ThreadQuotes } from './threadQuotesContext';

const NO_READINGS: ThreadReadings = {};

interface ReadingsProps {
  quotes: ThreadQuotes;
  /** False hands base no readings: the server does not run the pack. */
  offered: boolean;
  Readings: ComponentType<ThreadReadingsProps>;
  children: ReactNode;
}

/** The quotes as the base surfaces read them: a price wakeup's distance at the
 *  last trade, and the whole quote for the pack's own chips. */
function ThreadQuoteReadings({ quotes, offered, Readings, children }: ReadingsProps) {
  const { bySymbol } = quotes;
  const readings = useMemo<ThreadReadings>(() => (offered ? {
    wakeupPrice: (symbol) => lastTrade(bySymbol[symbol]),
    quotes: bySymbol,
  } : NO_READINGS), [bySymbol, offered]);
  return (
    <ThreadQuotesContext value={quotes}>
      <Readings value={readings}>{children}</Readings>
    </ThreadQuotesContext>
  );
}

const FixtureReadings = threadReadingsProvider('finance', THREAD_READINGS);

/** Fixed quotes for everything inside, for a fixture with no market data to read. */
export function FixedThreadQuotes({ quotes, children }: { quotes: ThreadQuotes; children: ReactNode }) {
  return <ThreadQuoteReadings quotes={quotes} offered Readings={FixtureReadings}>{children}</ThreadQuoteReadings>;
}

/** A caret names an index, which the quote API asks for without it. */
function quoteRef(symbol: string): QuoteRef {
  return symbol.startsWith('^') ? { kind: 'index', symbol: symbol.slice(1) } : { kind: 'stock', symbol };
}

/** The watched tickers, then each armed price wakeup's not already watched,
 *  as one key so the list keeps its identity while the tray's changes around it. */
function quotedSymbolsKey(contents: TrayContents | null): string {
  const symbols = new Set(contents?.watch?.symbols ?? []);
  for (const w of contents?.wakeups?.items ?? []) {
    const price = armedPrice(w);
    if (price) symbols.add(price.symbol);
  }
  return [...symbols].join(',');
}

interface QuotesProps extends Omit<ReadingsProps, 'quotes'> {
  symbols: readonly string[];
  active: boolean;
}

function Quotes({ symbols, active, offered, Readings, children }: QuotesProps) {
  const refs = useMemo(() => symbols.map(quoteRef), [symbols]);
  const [lineReaders, setLineReaders] = useState(0);
  const askLines = useCallback(() => {
    setLineReaders((n) => n + 1);
    return () => setLineReaders((n) => n - 1);
  }, []);
  const status = useMarketStatus(active);
  const tiles = useQuoteTiles(refs, active, status, { lines: lineReaders > 0 });
  const value = useMemo<ThreadQuotes>(() => ({
    phase: marketPhase(status),
    bySymbol: Object.fromEntries(symbols.map((symbol, i) => {
      const { price, pct, ext, places, currency, line, live } = tiles[i];
      return [symbol, { price, pct, ext, places, currency: quoteCurrency(currency, symbol), line, live }];
    })),
  }), [symbols, tiles, status]);
  return (
    <QuoteLinesContext value={askLines}>
      <ThreadQuoteReadings quotes={value} offered={offered} Readings={Readings}>{children}</ThreadQuoteReadings>
    </QuoteLinesContext>
  );
}

/**
 * Quotes for what the tray follows, for everything inside. Read only while
 * the chat is the one in front (`active`: the page keeps others mounted out of
 * sight), the page is on screen, and the server runs the pack.
 */
export function ThreadQuotesProvider({ contents, active, offered, Readings, children }: ThreadProviderProps) {
  const key = quotedSymbolsKey(contents);
  const symbols = useMemo(() => (key ? key.split(',') : []), [key]);
  const visible = usePageVisible();
  const reading = offered && active && visible && symbols.length > 0;
  return (
    <LiveQuotesProvider active={reading}>
      <Quotes symbols={symbols} active={reading} offered={offered} Readings={Readings}>{children}</Quotes>
    </LiveQuotesProvider>
  );
}
