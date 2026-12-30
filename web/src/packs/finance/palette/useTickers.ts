import { useState } from 'react';
import { useSymbolSearch } from '@/hooks/useSymbolSearch';
import { resolveDualName } from '@/lib/displayName';
import { readMarkedTicker, readTypedTicker, type StockSearchHit } from '@/lib/marketUtils';
import { readRecentTickers } from '@/lib/recentTickers';
import { queryWords } from '@/lib/textMatch';
import { useStorageUser } from '@/lib/userStorage';
import type { Hit } from '@/components/CommandPalette/search';
import type { PaletteFindAsk, PaletteFound } from '@/packs/slots/palette';
import { boostOwnTickers } from './ownTickers';
import { tickerRow } from './tickerRow';
import { useOwnTickers } from './useOwnTickers';

/** How many tickers the view of everything asks for and shows, and the tickers view, which is tickers alone and shows all it finds. */
const ASKED = { all: 6, alone: 12 } as const;
const SHOWN = { all: 5, alone: Infinity } as const;
const RECENT = { all: 3, alone: 8 } as const;

/** The tickers this user opened a chart on lately, read again when the signed-in user changes under an open palette (a sign-in in another tab). */
function useRecentTickers() {
  const storageUser = useStorageUser();
  const [recent, setRecent] = useState(() => ({ user: storageUser, tickers: readRecentTickers() }));
  if (recent.user !== storageUser) setRecent({ user: storageUser, tickers: readRecentTickers() });
  return recent.tickers;
}

/**
 * The tickers the symbol search finds for the query: the symbol typed first,
 * or the listing a bare exchange code means (`0700` is `0700.HK`), then the
 * user's own that it names (held, watched, opened lately), then the search's
 * order. Before a word is typed, the charts opened lately.
 */
export function useTickers({ query, view, verbs: v }: PaletteFindAsk): PaletteFound {
  const recent = useRecentTickers();
  const scale = view === 'alone' ? 'alone' : 'all';
  const enabled = view !== null && queryWords(query).length > 0;
  const { hits, loading } = useSymbolSearch(query, ASKED[scale], { enabled });
  const own = useOwnTickers(enabled, recent);
  const typed = readTypedTicker(query);
  const marked = readMarkedTicker(query);
  // The hits everyone means: the symbol as typed, or the listings of a bare
  // code. `2024` is not marked one: it is as likely a year, whatever has it.
  const bareCode = /^\d+$/.test(typed ?? '');
  const isMeant = (hit: StockSearchHit) =>
    bareCode ? !!marked && (hit.match === 'exact' || hit.symbol === typed) : hit.symbol.toUpperCase() === typed;
  // The last query's hits stay while the next one loads; they answer
  // another question, so no row offers them.
  const found: Hit[] = (loading || !enabled ? [] : boostOwnTickers(hits, query, own).slice(0, ASKED[scale]))
    .map((hit, index) => {
      const name = resolveDualName(hit, hit.symbol);
      return {
        rank: isMeant(hit) ? -1 : index,
        item: tickerRow(hit.symbol, name.named ? name.primary : '', hit.exchangeShortName || hit.stockExchange || undefined, v),
      };
    })
    .sort((a, b) => a.rank - b.rank);
  // A symbol in a form no word takes is a chart even when the search did not
  // confirm it (it missed the symbol, or failed): Enter opens it rather than
  // asking. A plain word waits on a hit to say it is a ticker.
  if (enabled && marked && !loading && !found.some((hit) => hit.rank < 0)) {
    found.unshift({ rank: -1, item: tickerRow(marked, '', undefined, v) });
  }
  return {
    hits: found.slice(0, SHOWN[scale]),
    recent: recent.slice(0, RECENT[scale]).map((row) => ({ item: tickerRow(row.symbol, '', v.t('commandPalette:palette.kind.chart'), v), at: row.at })),
    loading,
    waits: !!typed && loading,
  };
}
