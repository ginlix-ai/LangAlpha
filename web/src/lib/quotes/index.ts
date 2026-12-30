/**
 * Unified frontend quote layer. See quoteBatcher.ts for the coalescing design.
 */
export { quoteQueryOptions, useQuote, useQuotes } from './useQuotes';
export type { UseQuoteOptions, UseQuoteResult, UseQuotesOptions, UseQuotesResult } from './useQuotes';
export { getQuoteBatcher, QuoteBatcher, quoteKey, stockKey, indexKey, BATCH_WINDOW_MS } from './quoteBatcher';
export type { QuoteRow } from './quoteBatcher';
export { isOverdue, overdueSince } from './overdue';
export type { QuoteRefresh } from './overdue';
export { snapshotToStockPrice } from './quoteAdapters';
export { regularOnlyClose, writeQuoteFromWs } from './quoteWriteThrough';
export type { WsQuoteFields } from './quoteWriteThrough';
