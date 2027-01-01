import { useCallback, useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useToast } from '@/components/ui/use-toast';
import { addWatchlistItem, deleteWatchlistItem, type AddWatchlistItemPayload } from '../utils/watchlistItems';
import { watchlistItemsQuery, watchlistsQuery } from '@/packs/finance/hooks/membershipQueries';
import { useQuotes, snapshotToStockPrice, type UseQuotesOptions } from '@/lib/quotes';
import { quoteCurrency } from '@/lib/bars/exchanges';
import { quotePlaces } from '@/lib/bars/currencyDisplay';
import type { QuoteRow } from '../widgets/framework/snapshotSerializers';
import type { ExtendedSessionFields, StockPrice } from '@/types/market';

export interface WatchlistRow {
  watchlist_item_id: string;
  symbol: string;
  price: number;
  change: number;
  changePercent: number;
  isPositive: boolean;
  quoteAvailable?: boolean;
  /** ISO code the snapshot was quoted in; null on a payload that predates it. */
  currency: string | null;
  /** The snapshot's asset class: an `index` row prints a level, not a price. */
  assetClass: string | null;
  /** Places its prices print up to (lib/bars `quotePlaces`), from the quote's own currency and asset class. */
  places: number;
  session?: ExtendedSessionFields;
  [key: string]: unknown;
}

/** A row as the agent reads it: the figures the user sees, in the currency
 *  the user sees them in, so a CN¥ price never reaches the agent as dollars. */
export function watchlistQuoteRow(r: WatchlistRow): QuoteRow {
  const hasQuote = r.quoteAvailable !== false;
  return {
    symbol: r.symbol,
    price: hasQuote ? r.price : undefined,
    change: hasQuote ? r.change : undefined,
    changePercent: hasQuote ? r.changePercent : undefined,
    currency: quoteCurrency(r.currency, r.symbol, r.assetClass),
  };
}

/** A rejected call as the watchlist and portfolio toasts read it. */
export interface ApiError {
  response?: {
    status?: number;
    data?: {
      detail?: string;
      message?: string;
      [key: string]: unknown;
    };
  };
  message?: string;
}

/**
 * Shared hook for watchlist data fetching and CRUD operations.
 * Used by both Dashboard and MarketView sidebar.
 * Refactored to use TanStack Query for optimal polling and caching.
 */
export function useWatchlistData({ followTicks }: Pick<UseQuotesOptions, 'followTicks'> = {}) {
  const { t } = useTranslation();
  const { toast } = useToast();
  const queryClient = useQueryClient();

  // Watchlist membership (items) is its own query so add/delete invalidation and
  // polling still key on ['watchlistData']; the per-symbol quotes come from the
  // shared quote layer so overlapping watchlists/portfolios share one fetch.
  const { data: itemsData, isLoading: itemsLoading } = useQuery({
    ...watchlistItemsQuery,
    refetchInterval: 60000,
    refetchIntervalInBackground: false,
  });

  const { items, currentWatchlistId } = itemsData ?? { items: [], currentWatchlistId: null };

  const symbols = useMemo(
    () => items.map((i) => String(i.symbol || '').trim().toUpperCase()).filter(Boolean),
    [items]
  );

  const { quotes, isLoading: quotesLoading } = useQuotes(symbols, {
    staleTime: 1000 * 30,
    refetchInterval: 60000,
    followTicks,
  });

  const rows = useMemo<WatchlistRow[]>(() => {
    if (!items.length) return [];
    const bySym: Record<string, StockPrice> = Object.fromEntries(
      symbols.map((s) => [s, snapshotToStockPrice(s, quotes[s])])
    );
    return items.map((i) => {
      const sym = String(i.symbol || '').trim().toUpperCase();
      const p = bySym[sym] || {} as Partial<StockPrice>;
      const quoteAvailable = p.quoteAvailable !== false && p.price != null;
      const price = quoteAvailable ? p.price ?? 0 : 0;
      const currency = p.currency ?? null;
      const assetClass = quotes[sym]?.asset_class ?? null;
      return {
        watchlist_item_id: i.watchlist_item_id,
        symbol: sym,
        price,
        change: quoteAvailable ? p.change ?? 0 : 0,
        changePercent: quoteAvailable ? p.changePercent ?? 0 : 0,
        isPositive: quoteAvailable ? p.isPositive ?? true : true,
        quoteAvailable,
        session: p.session,
        currency,
        assetClass,
        places: p.places ?? quotePlaces(sym, {}),
      };
    });
  }, [items, symbols, quotes]);

  // Keep the skeleton up until both membership and its quotes have resolved —
  // preserves the single-query loading semantics widgets relied on.
  const loading = itemsLoading || (symbols.length > 0 && quotesLoading);

  const handleAdd = useCallback(
    async (itemData: AddWatchlistItemPayload): Promise<boolean> => {
      try {
        const watchlistId = currentWatchlistId
          ?? (await queryClient.fetchQuery({ ...watchlistsQuery(), staleTime: 0 }))[0]?.id;
        await addWatchlistItem(watchlistId, itemData);
        // Invalidation alone can join a first read that predates this write.
        await queryClient.cancelQueries({ queryKey: watchlistItemsQuery.queryKey });
        queryClient.invalidateQueries({ queryKey: watchlistItemsQuery.queryKey });

        toast({
          title: t('dashboard:watchlistToast.added'),
          description: t('dashboard:watchlistToast.addedBody', { symbol: itemData.symbol }),
        });
        return true;
      } catch (e: unknown) {
        const err = e as ApiError;
        console.error('Add watchlist item failed:', err?.response?.status, err?.response?.data, err?.message);

        const status = err?.response?.status;
        // A 422's detail is a list, not text; only a string can be shown or matched.
        const raw = err?.response?.data?.detail || err?.response?.data?.message;
        const msg = typeof raw === 'string' ? raw : '';

        if (status === 409 || msg.toLowerCase().includes('already exists')) {
          toast({
            variant: 'destructive',
            title: t('dashboard:watchlistToast.duplicate'),
            description: t('dashboard:watchlistToast.duplicateBody', { symbol: itemData.symbol }),
          });
        } else {
          toast({
            variant: 'destructive',
            title: t('dashboard:watchlistToast.addFailed'),
            description: msg || t('dashboard:watchlistToast.addFailedBody'),
          });
        }
        return false;
      }
    },
    [currentWatchlistId, queryClient, toast, t]
  );

  const handleDelete = useCallback(
    async (itemId: string) => {
      try {
        await deleteWatchlistItem(currentWatchlistId, itemId);
        queryClient.invalidateQueries({ queryKey: watchlistItemsQuery.queryKey });
      } catch (e: unknown) {
        const err = e as ApiError;
        console.error('Delete watchlist item failed:', err?.response?.status, err?.response?.data, err?.message);
        toast({
          variant: 'destructive',
          title: t('dashboard:watchlistToast.removeFailed'),
          description: t('dashboard:watchlistToast.removeFailedBody'),
        });
      }
    },
    [currentWatchlistId, queryClient, toast, t]
  );

  return {
    rows,
    loading,
    // A failed refresh can leave a usable list in the cache.
    loaded: itemsData !== undefined,
    handleAdd,
    handleDelete,
  };
}
