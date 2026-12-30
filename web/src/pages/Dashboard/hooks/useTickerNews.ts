import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { getNews } from '../utils/api';
import {
  type DashboardNewsItem,
  NEWS_POLL_INTERVAL_MS,
  NEWS_STALE_MS,
  mapNewsResults,
} from '../utils/newsItem';
import { useCnNewsEligibility } from './useCnNewsEligibility';

// Back-compat alias — the news-item shape is shared across all dashboard feeds.
export type TickerNewsItem = DashboardNewsItem;

const MAX_NEWS_TICKERS = 50;

interface TickerNewsFeed {
  items: TickerNewsItem[];
  loading: boolean;
  /** The feed could not be read and no earlier stories stand in for it. */
  failed: boolean;
}

interface TickerRow {
  symbol: string;
  [key: string]: unknown;
}

/**
 * Fetches news for a list of ticker rows.
 * @param rows - Array of objects with a `symbol` property
 * @param cacheKey - Distinguishes feeds that share tickers (e.g. 'portfolio', 'watchlist')
 * @param provider - The news provider to target (e.g. 'tickertick')
 */
export function useTickerNews(rows: TickerRow[], cacheKey: string, provider: string): TickerNewsFeed {
  // The news API refuses a request naming more than 50 tickers, so a long
  // portfolio or watchlist asks for its first 50 distinct symbols' news. A
  // symbol held in several accounts is a row per account.
  const tickers = [...new Set((rows || []).map((r) => r.symbol).filter(Boolean))].slice(
    0,
    MAX_NEWS_TICKERS,
  );
  // Sorted so row reordering doesn't churn the query key. The ticker set,
  // cacheKey, and provider are all in the key, so a change refetches and two
  // providers' feeds never serve each other's articles.
  const tickerKey = [...tickers].sort().join(',');
  const hasTickers = tickers.length > 0;

  const query = useQuery<TickerNewsItem[]>({
    queryKey: ['dashboard', 'tickerNews', cacheKey, provider, tickerKey],
    queryFn: async () => {
      const data = await getNews({ tickers, limit: 50, provider });
      return data.results?.length > 0 ? mapNewsResults(data.results) : [];
    },
    enabled: hasTickers,
    staleTime: NEWS_STALE_MS,
    refetchInterval: NEWS_POLL_INTERVAL_MS,
    refetchIntervalInBackground: false,
  });

  return {
    items: hasTickers ? (query.data ?? []) : [],
    loading: hasTickers && query.isLoading,
    failed: hasTickers && query.isError && !query.data?.length,
  };
}

const publishedMs = (item: TickerNewsItem) => Date.parse(item.publishedAt ?? '') || 0;

/**
 * News on the symbols a user holds or watches. An eligible CN user's list also
 * asks the Chinese feed, the one that covers most A-shares; the two feeds read
 * as one, newest first.
 */
export function useListNews(
  list: { rows: TickerRow[]; loaded: boolean; loading: boolean },
  cacheKey: string,
): TickerNewsFeed & { noSymbols: boolean } {
  const cnEligible = useCnNewsEligibility();
  const main = useTickerNews(list.rows, cacheKey, 'tickertick');
  const cn = useTickerNews(cnEligible ? list.rows : [], cacheKey, 'tushare');

  const items = useMemo(() => {
    if (cn.items.length === 0) return main.items;
    const byId = new Map([...main.items, ...cn.items].map((item) => [item.id, item]));
    return [...byId.values()].sort((a, b) => publishedMs(b) - publishedMs(a));
  }, [main.items, cn.items]);

  return {
    items,
    loading: main.loading || cn.loading || (!list.loaded && list.loading)
      || (cnEligible === null && list.rows.length > 0),
    failed: main.failed || cn.failed || (!list.loaded && !list.loading),
    noSymbols: list.loaded && list.rows.length === 0,
  };
}
