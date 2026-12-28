/** Market data types — indices, snapshots, stock quotes, chart data */

// --- Index Data ---

export interface SparklinePoint {
  time: string;
  val: number;
}

export interface IndexData {
  symbol: string;
  name: string;
  price: number;
  change: number;
  changePercent: number;
  isPositive: boolean;
  sparklineData: SparklinePoint[];
  quoteAvailable?: boolean;
  /** ET date (YYYY-MM-DD) of the trading session the price/sparkline reflect. */
  asOfDate?: string;
  previousClose?: number | null;
}

export interface IndicesResponse {
  indices: IndexData[];
  failedCount: number;
}

// --- Freshness ---

/**
 * Freshness measured at the REST boundary against the venue clock. The
 * declared tier says what a provider sells; this says what actually arrived,
 * so `measured: false` (nothing carried a timestamp) means the label is only
 * the declaration repeated back.
 */
export interface Freshness {
  /** Newest bar/print that should exist now (Unix ms). */
  expected_latest?: number | null;
  /** Newest bar/print actually served (Unix ms). */
  actual_latest?: number | null;
  /** Seconds behind: for bars, the finished ones not served, in trading time;
   *  on a closed venue, the shortfall against the final bar. */
  lag_s?: number | null;
  label: 'live' | 'delayed' | 'stale' | 'incomplete' | 'unknown';
  measured: boolean;
  /** Provider that filled the measured series or quote. */
  source?: string | null;
  /** Bar interval the measurement is against; null for quotes. */
  interval?: string | null;
  /** Venue fully closed when measured: a live row is the session's final
   *  print, not a moving price. Null when no venue resolved. */
  closed?: boolean | null;
}

/** Freshness a provider declares it sells for a quote. */
export type QuoteTier = 'realtime' | 'delayed_15m' | 'eod';

// --- Stock Snapshot ---

/**
 * One snapshot row as the snapshot endpoints send it (batch and single-symbol
 * alike). The one wire type: the quote layer's `QuoteRow` and the dashboard's
 * `SnapshotEntry` are this row, so a field the backend adds is declared once.
 * An absent value arrives as null.
 */
export interface SnapshotData {
  symbol: string;
  /** The request's own spellings this row answers (`600519.SS` asked, `600519.SH` shown). */
  requested?: string[] | null;
  price?: number | null;
  /** ISO 4217 code the prices are quoted in, resolved per symbol by the API. */
  currency?: string | null;
  /** `index` quotes a level in points, not a price. */
  asset_class?: string | null;
  change?: number | null;
  change_percent?: number | null;
  previous_close?: number | null;
  name?: string | null;
  name_local?: string | null;
  name_en?: string | null;
  open?: number | null;
  high?: number | null;
  low?: number | null;
  volume?: number | null;
  last_minute_close?: number | null;
  regular_close?: number | null;
  regular_trading_change?: number | null;
  regular_trading_change_percent?: number | null;
  early_trading_change?: number | null;
  early_trading_change_percent?: number | null;
  late_trading_change?: number | null;
  late_trading_change_percent?: number | null;
  /** Absent for a name that has not traded overnight. */
  overnight_trading_change?: number | null;
  overnight_trading_change_percent?: number | null;
  source?: string | null;
  /** Freshness the filling provider declares; the quote batcher narrows it with `asQuoteTier`. */
  tier?: QuoteTier | null;
  /** Time of the quoted print (Unix ms) when the provider reports one: the latest of the trade, quote and update stamps. */
  as_of?: number | null;
  /** When the last trade printed (Unix ms); null when unknown. */
  last_trade_at?: number | null;
  /** The row quotes the regular session alone and does not roll overnight (FMP, yfinance, a daily bar). */
  regular_only?: boolean | null;
  /** Freshness measured for this quote at response time. */
  freshness?: Freshness | null;
  [key: string]: unknown;
}

export interface SnapshotBatchResponse {
  snapshots?: SnapshotData[];
  results?: SnapshotData[];
  data?: SnapshotData[];
  count?: number;
}

// --- Stock Price ---

/** A quote row's fields an extended-hours split reads (`splitSession`), as `sessionFields` reads them off a snapshot. */
export interface ExtendedSessionFields {
  source?: string;
  /** The row's own price as served, before a live tick is laid over it. */
  price?: number | null;
  previousClose?: number | null;
  regularClose?: number | null;
  regularTradingChange?: number | null;
  regularTradingChangePercent?: number | null;
  lastMinuteClose?: number | null;
  earlyTradingChange?: number | null;
  lateTradingChange?: number | null;
  earlyTradingChangePercent?: number | null;
  lateTradingChangePercent?: number | null;
  overnightTradingChange?: number | null;
  overnightTradingChangePercent?: number | null;
  /** When the last trade printed (Unix ms). */
  lastTradeAt?: number | null;
  /** That trade's price, on a row that carries it (a tool's; the quote route's rows do not). */
  lastTradePrice?: number | null;
  /** The row quotes the regular session alone and does not roll overnight. */
  regularOnly?: boolean | null;
}

export interface StockPrice {
  symbol: string;
  /** ISO 4217 code from the snapshot; absent on older payloads. */
  currency?: string | null;
  price: number;
  change: number;
  changePercent: number;
  isPositive: boolean;
  quoteAvailable?: boolean;
  /** Places this listing's prices print up to (lib/bars `quotePlaces`). */
  places: number;
  /** The extended-session fields; absent when there is no quote. */
  session?: ExtendedSessionFields;
}

// --- Chart Data ---

export interface ChartDataPoint {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

export interface FetchStockDataResult {
  data: ChartDataPoint[];
  error?: string;
  fiftyTwoWeekHigh?: number;
  fiftyTwoWeekLow?: number;
}

// --- Stock Quote ---

export interface StockInfo {
  Symbol: string;
  /** Null when no source names the listing; the reader decides what stands in. */
  Name: string | null;
  NameLocal?: string | null;
  NameEn?: string | null;
  Exchange: string;
  Price: number | null;
  Open: number | null;
  High: number | null;
  Low: number | null;
  Volume?: number | null;
  '52WeekHigh': number | null;
  '52WeekLow': number | null;
  AverageVolume: number | null;
  SharesOutstanding: number | null;
  MarketCapitalization: number | null;
  DividendYield: number | null;
}

export interface RealTimePrice {
  symbol: string;
  price: number;
  /** The regular session's; null before it opens. */
  open: number | null;
  high: number | null;
  low: number | null;
  /** Null for a row that holds its last close and states no move. */
  change: number | null;
  changePercent: number | null;
  volume: number | null;
  previousClose: number | null;
}

export interface StockQuoteResult {
  stockInfo: StockInfo;
  realTimePrice: RealTimePrice | null;
  snapshot: SnapshotData | null;
}

// --- Market Status ---

export interface MarketStatus {
  market: string;
  serverTime: string;
  exchanges: Record<string, unknown>;
  currencies: Record<string, unknown>;
  [key: string]: unknown;
}

// --- WebSocket ---

export type MarketType = 'stock' | 'index' | 'crypto' | 'forex';
export type WSInterval = 'second' | 'minute';
