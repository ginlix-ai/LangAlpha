import { useMemo } from 'react';
import { quoteKey, useQuotes } from '@/lib/quotes';
import type { PaletteItem } from '@/components/CommandPalette/types';
import type { PaletteRowReading } from '@/packs/slots/palette';
import { TICKERS } from './kind';
import { QuoteFigures } from './TickerFigures';

/**
 * Each ticker row's price and change, from one quote request for every
 * ticker on screen, and the name its quote carries for a row with none.
 */
export function useTickerReadings(rows: readonly PaletteItem[]): (item: PaletteItem) => PaletteRowReading {
  const symbols = useMemo(() => rows.flatMap((item) => (item.of?.kind === TICKERS ? [item.of.key] : [])), [rows]);
  const { quotes } = useQuotes(symbols, { refetchInterval: false });
  return (item) => {
    const symbol = item.of!.key;
    const quote = quotes[quoteKey(symbol)];
    return {
      title: quote?.name ?? '',
      trailing: <QuoteFigures symbol={symbol} quote={quote} className="command-palette-trailing command-palette-quote" />,
    };
  };
}
