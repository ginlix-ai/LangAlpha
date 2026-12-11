/**
 * MarketView API utilities
 * All backend endpoints used by the MarketView page
 */
import { api } from '@/api/client';
import { normalizeIndexKey } from '@/lib/marketUtils';
import { isIndexFamilySpelling } from '@/lib/bars/exchanges';
import type { RealTimePrice, SnapshotData, StockInfo, StockQuoteResult } from '@/types/market';
import type { CompanyOverviewArtifact } from '@/lib/quotes/overview';
import type { StoredChartLayer } from '../types/chartLayer';

// Legacy full-window bar loader now lives in lib/bars (so lib/ never imports a
// page); re-exported for page-internal callers that still import it from here.
export { fetchStockData } from '@/lib/bars/legacyBars';
export type { StockDataResult } from '@/lib/bars/legacyBars';

const baseURL = api.defaults.baseURL;

/**
 * Build the WebSocket URL for the market data aggregate stream.
 * Converts the HTTP baseURL (e.g. http://localhost:8000) to ws:// scheme.
 * @param {string} [market='stock'] - Market type (stock, index, crypto, forex)
 * @param {string} [interval='second'] - Aggregate interval (second, minute)
 * @returns {string} Full WS URL with path
 */
export function getMarketDataWSUrl(market: string = 'stock', interval: string = 'second'): string {
  const wsBase = baseURL
    ? (baseURL as string).replace(/^http/, 'ws')
    : `${window.location.protocol === 'https:' ? 'wss:' : 'ws:'}//${window.location.host}`;
  return `${wsBase}/ws/v1/market-data/aggregates/${market}?interval=${interval}`;
}

/**
 * GET /api/v1/market-data/snapshots/stocks/{symbol} — single stock snapshot
 * Returns snapshot data with name, price, change, previous_close, open, high, low, volume, etc.
 */
export async function fetchSnapshot(symbol: string, { signal }: { signal?: AbortSignal } = {}): Promise<SnapshotData | null> {
  if (!symbol || !symbol.trim()) throw new Error('Symbol is required');
  const symbolUpper = symbol.trim().toUpperCase();
  const isIndex = isIndexFamilySpelling(symbolUpper);
  const norm = normalizeIndexKey(symbolUpper);
  const endpoint = isIndex
    ? `/api/v1/market-data/snapshots/indexes?symbols=${encodeURIComponent(norm)}`
    : `/api/v1/market-data/snapshots/stocks/${encodeURIComponent(symbolUpper)}`;
  try {
    const { data } = await api.get(endpoint, { signal });
    // Single stock endpoint returns SnapshotData directly;
    // index batch returns { snapshots: [...], count } — extract first match
    if (isIndex) {
      const results: SnapshotData[] = data?.snapshots || data?.results || [];
      if (Array.isArray(results)) return results.find((s: SnapshotData) => normalizeIndexKey(s.symbol) === norm) || results[0] || null;
      return null;
    }
    return data || null;
  } catch (error: unknown) {
    if (error instanceof Error && (error.name === 'CanceledError' || error.name === 'AbortError')) throw error;
    console.error('Error fetching snapshot:', error);
    return null;
  }
}

/**
 * Pure transform: raw snapshot row → { stockInfo, realTimePrice, snapshot }.
 * A null/price-less snapshot yields the fallback shape (no realTimePrice). Kept
 * side-effect-free so both `fetchStockQuote` and the quote-layer-driven
 * `useStockData` derive an identical result from the same snapshot.
 *
 * A row rolled to the coming trade date has no price of its own until its
 * regular session trades (overnight, pre-market, and the closed hour before
 * them). It holds the last official close, its previous close, which is what
 * the header leads with then; the row's change is the extended session's.
 */
export function mapSnapshotToStockQuote(symbol: string, snap: SnapshotData | null): StockQuoteResult {
  const symbolUpper = symbol.trim().toUpperCase();
  const fallbackInfo: StockInfo = {
    Symbol: symbolUpper,
    // No name and no exchange yet: invent neither a company name nor a venue
    // (a CN or HK listing is not on NASDAQ).
    Name: null,
    Exchange: '',
    Price: 0,
    Open: 0,
    High: 0,
    Low: 0,
    '52WeekHigh': null,
    '52WeekLow': null,
    AverageVolume: null,
    SharesOutstanding: null,
    MarketCapitalization: null,
    DividendYield: null,
  };

  const price = snap?.price ?? snap?.previous_close ?? null;
  if (!snap || price == null) {
    return { stockInfo: fallbackInfo, realTimePrice: null, snapshot: null };
  }

  const previousClose = snap.previous_close ?? 0;
  // A held close has no move of its own: no change rather than a zero one.
  const held = snap.price == null;
  const derived = held ? null : price - previousClose;
  const change = snap.change ?? derived;
  const changePct = snap.change_percent != null
    ? parseFloat(snap.change_percent.toFixed(2))
    : derived == null ? null
      : (previousClose ? parseFloat((((snap.change ?? derived) / previousClose) * 100).toFixed(2)) : 0);

  const stockInfo: StockInfo = {
    Symbol: symbolUpper,
    Name: snap.name || null,
    NameLocal: snap.name_local,
    NameEn: snap.name_en,
    Exchange: '',
    Price: price,
    Open: snap.open ?? null,
    High: snap.high ?? null,
    Low: snap.low ?? null,
    Volume: snap.volume ?? 0,
    '52WeekHigh': null,
    '52WeekLow': null,
    AverageVolume: null,
    SharesOutstanding: null,
    MarketCapitalization: null,
    DividendYield: null,
  };

  const realTimePrice: RealTimePrice = {
    symbol: symbolUpper,
    price,
    open: snap.open ?? null,
    high: snap.high ?? null,
    low: snap.low ?? null,
    change,
    changePercent: changePct,
    volume: snap.volume ?? 0,
    previousClose,
  };

  return { stockInfo, realTimePrice, snapshot: snap };
}

/**
 * Consolidated stock quote — uses snapshot endpoint for accurate price/change data.
 * Returns { stockInfo, realTimePrice, snapshot } where snapshot is the raw snapshot data.
 */
export async function fetchStockQuote(symbol: string, { signal }: { signal?: AbortSignal } = {}): Promise<StockQuoteResult> {
  if (!symbol || !symbol.trim()) {
    throw new Error('Symbol is required');
  }

  try {
    const snap = await fetchSnapshot(symbol, { signal });
    return mapSnapshotToStockQuote(symbol, snap);
  } catch (error: unknown) {
    if (error instanceof Error && (error.name === 'CanceledError' || error.name === 'AbortError')) {
      throw error;
    }
    console.error('Error fetching stock quote:', error);
    return mapSnapshotToStockQuote(symbol, null);
  }
}


/**
 * Fetch company overview data (fundamentals, analyst ratings, earnings, revenue breakdown).
 * Uses backend API endpoint: GET /api/v1/market-data/stocks/{symbol}/overview
 *
 * @param {string} symbol - Stock symbol
 * @param {Object} [options] - Additional options
 * @param {AbortSignal} [options.signal] - AbortController signal for cancellation
 * @returns {Promise<Object>} Company overview data
 */
export async function fetchCompanyOverview(symbol: string, { signal }: { signal?: AbortSignal } = {}): Promise<CompanyOverviewArtifact> {
  if (!symbol || !symbol.trim()) {
    throw new Error('Symbol is required');
  }
  const { data } = await api.get(
    `/api/v1/market-data/stocks/${encodeURIComponent(symbol.trim().toUpperCase())}/overview`,
    { signal }
  );
  return data;
}

/**
 * Fetch analyst data (price targets + grades) for a stock symbol.
 * Uses backend API endpoint: GET /api/v1/market-data/stocks/{symbol}/analyst-data
 *
 * @param {string} symbol - Stock symbol
 * @param {Object} [options] - Additional options
 * @param {AbortSignal} [options.signal] - AbortController signal for cancellation
 * @returns {Promise<Object>} Analyst data with priceTargets and grades
 */
export async function fetchAnalystData(symbol: string, { signal }: { signal?: AbortSignal } = {}): Promise<unknown> {
  if (!symbol || !symbol.trim()) {
    throw new Error('Symbol is required');
  }
  try {
    const { data } = await api.get(
      `/api/v1/market-data/stocks/${encodeURIComponent(symbol.trim().toUpperCase())}/analyst-data`,
      { signal }
    );
    return data;
  } catch (error: unknown) {
    if (error instanceof Error && (error.name === 'CanceledError' || error.name === 'AbortError')) {
      throw error;
    }
    console.error('Error fetching analyst data:', error);
    return null;
  }
}

/**
 * Delete a thread
 * @param {string} threadId - Thread ID to delete
 * @returns {Promise<void>}
 */
export async function deleteMarketThread(threadId: string): Promise<void> {
  if (!threadId || threadId === '__default__') {
    return; // Don't delete default placeholder
  }
  try {
    await api.delete(`/api/v1/threads/${threadId}`);
  } catch (error: unknown) {
    // Silently fail - thread might already be deleted
    console.warn('[MarketView] Failed to delete thread:', threadId, error);
  }
}

/**
 * Every layer the agent published on `symbol`'s charts in a workspace, all
 * timeframes, as the server stores them.
 */
export async function fetchChartLayers(
  workspaceId: string,
  symbol: string,
  signal?: AbortSignal,
): Promise<StoredChartLayer[]> {
  const { data } = await api.get<{ charts: { layers?: StoredChartLayer[] }[] }>(
    `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/chart-annotations`,
    { params: { symbol }, signal },
  );
  return data.charts.flatMap((chart) => chart.layers ?? []);
}

/**
 * Remove one agent-published chart layer by its id (`layer.id`) from the
 * chart instance named by symbol and timeframe, as every chart-annotation
 * route names it.
 */
export async function deleteChartLayer(
  workspaceId: string,
  layerId: string,
  symbol: string,
  timeframe: string,
): Promise<void> {
  await api.delete(
    `/api/v1/workspaces/${encodeURIComponent(workspaceId)}/chart-annotations/items/${encodeURIComponent(layerId)}`,
    { params: { symbol, timeframe } },
  );
}
