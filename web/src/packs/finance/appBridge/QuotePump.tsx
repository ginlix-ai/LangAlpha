import { useEffect, useRef } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { overdueSince, useQuotes, type QuoteRow } from '@/lib/quotes';
import { OVERDUE_MS } from '@/lib/quotes/overdue';
import { queryKeys } from '@/lib/queryKeys';
import type { StreamPumpProps } from '@/packs/slots/bridge';
import useMarketDataWS from '@/pages/MarketView/hooks/useMarketDataWS';
import { toQuote, type QuoteArgs } from './methods';

function keysOf(subs: ReadonlyMap<string, QuoteArgs>, isIndex: boolean): string[] {
  const keys = new Set<string>();
  for (const sub of subs.values()) if (sub.isIndex === isIndex) sub.keys.forEach((k) => keys.add(k));
  return [...keys].sort();
}

/** How often rows are checked for having stopped refreshing, which changes no row and so no render. */
const OVERDUE_CHECK_MS = 15_000;

/** A row as last sent: what it held, in which language, and since when it was overdue. */
interface Sent {
  row: QuoteRow;
  locale: string;
  staleSince: number | null;
  /** When the row was last confirmed, as of the last look. */
  confirmed: number;
}

/**
 * `quotes.stream`'s pump, mounted only while a frame streams quotes. The
 * quotes are the page's own quote rows: the market socket writes each tick into its
 * symbol's row and the rows poll while it is down, so every row that changes
 * goes to the subscriptions that name it, and a new subscription gets the rows
 * there already. A row whose refreshes stop landing is sent again marked, and
 * once more as it recovers: per row, since the socket can keep one symbol
 * current while the poll fails for the rest.
 */
export function QuotePump({ subs, onEvent }: StreamPumpProps<QuoteArgs>): null {
  const queryClient = useQueryClient();
  const { subscribe, unsubscribe } = useMarketDataWS();
  const stockKeys = keysOf(subs, false);
  const { quotes: stocks } = useQuotes(stockKeys);
  const { quotes: indexes } = useQuotes(keysOf(subs, true), { isIndex: true });

  const socketKey = stockKeys.join(',');
  useEffect(() => {
    if (!socketKey) return;
    const list = socketKey.split(',');
    subscribe(list);
    return () => unsubscribe(list);
  }, [socketKey, subscribe, unsubscribe]);

  // A quote carries words in the app's language (its freshness label), made
  // as it is sent: a switch sends every row again in the new one, since a
  // closed market may not tick again today.
  const locale = useLocale();
  const now = useNow(OVERDUE_CHECK_MS);
  const sent = useRef(new Map<string, Map<string, Sent>>());
  useEffect(() => {
    for (const id of [...sent.current.keys()]) if (!subs.has(id)) sent.current.delete(id);
    for (const [id, { keys, isIndex }] of subs) {
      const rows = isIndex ? indexes : stocks;
      let mine = sent.current.get(id);
      if (!mine) sent.current.set(id, (mine = new Map()));
      for (const key of keys) {
        const row = rows[key];
        if (!row) continue;
        const last = mine.get(key);
        const refresh = queryClient.getQueryState(queryKeys.quote.detail(key));
        const confirmed = refresh?.dataUpdatedAt ?? 0;
        // Once said, it stands until the price is confirmed again. A hidden
        // page's polls pause, so there a row's age says nothing new.
        const stands = last?.staleSince != null && last.staleSince === confirmed;
        const staleSince = stands ? last.staleSince : document.hidden ? null : overdueSince(refresh, now);
        const same = last?.row === row && last.locale === locale && last.staleSince === staleSince;
        // The stream's first answer is read apart from this and may have marked
        // a row unmarked here, so a row confirmed after that long goes again.
        if (same && confirmed - last.confirmed <= OVERDUE_MS) {
          last.confirmed = confirmed;
          continue;
        }
        mine.set(key, { row, locale, staleSince, confirmed });
        onEvent(id, toQuote(key, row, staleSince));
      }
    }
  }, [subs, stocks, indexes, onEvent, locale, now, queryClient]);

  return null;
}
