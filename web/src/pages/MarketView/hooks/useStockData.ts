import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { mapSnapshotToStockQuote, fetchCompanyOverview, fetchAnalystData } from '../utils/api';
import { useQuote } from '@/lib/quotes';
import { isIndexFamilySpelling } from '@/lib/bars/exchanges';
import { marketStatusQuery, type MarketStatusData } from '@/lib/marketUtils';
import type { StockInfo, RealTimePrice, SnapshotData } from '@/types/market';
import type { CompanyOverviewArtifact } from '@/lib/quotes/overview';

interface AnalystOverlayData {
    priceTargets: {
        targetHigh?: number;
        targetLow?: number;
        targetConsensus?: number;
        [key: string]: unknown;
    } | null;
    grades: Array<{
        date?: string;
        action?: string;
        [key: string]: unknown;
    }>;
}

export interface UseStockDataReturn {
    stockInfo: StockInfo | null;
    realTimePrice: RealTimePrice | null;
    snapshotData: SnapshotData | null;
    overviewData: CompanyOverviewArtifact | null;
    overviewLoading: boolean;
    overlayData: AnalystOverlayData | null;
    marketStatus: MarketStatusData | null;
}

/**
 * useStockData Hook
 *
 * Extracts data fetching logic out of MarketView to improve modularity.
 * Uses TanStack Query to automatically handle AbortControllers, background refetching,
 * polling intervals, and aggressive caching out-of-the-box.
 */
export function useStockData(selectedStock: string | null): UseStockDataReturn {
    // 1. Stock Quote & Snapshot — sourced from the unified quote layer so this
    //    symbol shares one cache entry (and one poll) with the sidebar watchlist
    //    / portfolio showing it, and stays consistent with WS write-through.
    const { quote, isLoading: quoteLoading } = useQuote(selectedStock, {
        isIndex: isIndexFamilySpelling(selectedStock),
        // Polled while the socket streams the symbol too: a tick carries no
        // volume or previous close, and the header shows the tick's own price.
        refetchInterval: 60000,
        staleTime: 1000 * 10, // 10s fresh cache
    });

    // Derived from the cache entry of the symbol on screen, never mirrored
    // into state: a mirror held the previous symbol's price, currency and name
    // under the new ticker until its quote landed. Null while it is in flight,
    // so the header prints dashes rather than another company's figures.
    const quoteResponse = useMemo(() => {
        if (!selectedStock) return null;
        if (quote) return mapSnapshotToStockQuote(selectedStock, quote);
        if (!quoteLoading) return mapSnapshotToStockQuote(selectedStock, null);
        return null;
    }, [selectedStock, quote, quoteLoading]);

    // 2. Company Overview
    const { data: overviewData = null, isLoading: overviewLoading } = useQuery({
        queryKey: ['companyOverview', selectedStock],
        queryFn: ({ signal }) => fetchCompanyOverview(selectedStock!, { signal }),
        enabled: !!selectedStock,
        staleTime: 5 * 60 * 1000, // 5 minutes fresh
    });

    // 3. Analyst Data
    const { data: overlayData = null } = useQuery<AnalystOverlayData | null>({
        queryKey: ['analystData', selectedStock],
        queryFn: async ({ signal }) => {
            const analyst = await fetchAnalystData(selectedStock!, { signal }) as Record<string, unknown> | null;
            return analyst ? {
                priceTargets: (analyst.priceTargets as AnalystOverlayData['priceTargets']) || null,
                grades: (analyst.grades as AnalystOverlayData['grades']) || [],
            } : null;
        },
        enabled: !!selectedStock,
        staleTime: 5 * 60 * 1000, // 5 minutes fresh
    });

    // 4. Market Status
    const { data: marketStatus = null } = useQuery({
      ...marketStatusQuery(),
      refetchInterval: 60000,
      refetchIntervalInBackground: false,
    });

    // The quote row is the single source of realTimePrice — live WS ticks
    // override at display time (wsPrices in the consumer), never here; the
    // chart's head bar must not be lifted into it.
    return {
        stockInfo: quoteResponse?.stockInfo ?? null,
        realTimePrice: quoteResponse?.realTimePrice ?? null,
        snapshotData: quoteResponse?.snapshot ?? null,
        overviewData,
        overviewLoading,
        overlayData,
        marketStatus,
    };
}
