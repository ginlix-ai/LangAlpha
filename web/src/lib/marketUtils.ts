/**
 * Shared market utilities used across Dashboard and MarketView.
 */
import { api } from '@/api/client';
import { displaySpelling, venueLabelForSymbol } from '@/lib/bars/exchanges';
import { effectivePhase, type ExtendedHoursType } from '@/lib/bars/marketSession';
import { queryKeys } from '@/lib/queryKeys';
import { splitSession } from '@/packs/finance/quotes/sessionSplit';
import type { ExtendedSessionFields } from '@/types/market';

export interface MarketStatusData {
  market?: string;
  afterHours?: boolean;
  earlyHours?: boolean;
  /** The overnight session (21:00 to 04:00 New York); `market` reads `extended-hours` then. */
  overnight?: boolean;
  [key: string]: unknown;
}

/** A quote row as {@link sessionQuote} reads it: its own figures, and its extended-session fields beside them. */
export interface SessionRow {
  /** The listing, so a row that cannot trade overnight (an index, a foreign listing) is read as closed then. */
  symbol?: string | null;
  price?: number | null;
  change?: number | null;
  changePercent?: number | null;
  session?: ExtendedSessionFields | null;
}

/** One row of `GET /api/v1/market-data/search/stocks`. */
export interface StockSearchHit {
  symbol: string;
  name?: string;
  // CN/HK listings carry both spellings; `name` stays the single-name fallback
  // so callers that do not resolve a dual name are unaffected.
  nameLocal?: string;
  nameEn?: string;
  exchangeShortName?: string;
  stockExchange?: string;
  currency?: string;
  /** How directly the row answers the query, as the server's ranking read it. */
  match?: 'exact' | 'symbol_prefix' | 'name_word' | 'other';
}

interface StockSearchResult {
  query: string;
  results: StockSearchHit[];
  count: number;
}

/**
 * Normalize a symbol to its cache/lookup key spelling: trim, strip a leading
 * `^` index caret, uppercase. The single source for the caret-stripping
 * normalizer that MarketView/Dashboard/quote-layer all need.
 */
export function normalizeIndexKey(symbol: string): string {
  return String(symbol ?? '').trim().replace(/^\^/, '').toUpperCase();
}

const SESSION_LABEL: Record<ExtendedHoursType, { long: string; short: string }> = {
  pre: { long: 'Pre-Market', short: 'PM' },
  post: { long: 'After-Hours', short: 'AH' },
  overnight: { long: 'Overnight', short: 'ON' },
};

/** The extended session each phase of the market status is in; the regular session splits nothing. */
const PHASE_SESSION: Record<Exclude<MarketPhase, 'unknown'>, ExtendedHoursType | null> = {
  open: null,
  pre: 'pre',
  after: 'post',
  overnight: 'overnight',
  closed: 'post',
};

export interface SessionQuote {
  /**
   * The row's big number and its change: in an extended session the last
   * official close `splitSession` names, otherwise the row's own figures.
   */
  headline: { price: number | null; change: number | null; pct: number | null };
  /** The extended-hours print against its own anchor, when the venue is in one and the row carries it. */
  ext: {
    type: ExtendedHoursType;
    label: string;
    price: number;
    change: number | null;
    pct: number;
  } | null;
}

/**
 * Split a quote into its official close and its extended-hours move, the one
 * rule the stock header and every watchlist or portfolio row follow
 * (`splitSession`), with the session read off the market status. The headline
 * keeps the row's own figures unless the row shows an extended move. A live
 * tick (`livePrice`) stands in for the row's extended price.
 */
export function sessionQuote(
  marketStatus: MarketStatusData | null,
  row: SessionRow | null,
  {
    previousClose,
    livePrice = null,
    shortLabels = false,
  }: {
    previousClose?: number | null;
    livePrice?: number | null;
    shortLabels?: boolean;
  } = {},
): SessionQuote {
  const asIs: SessionQuote = { headline: { price: row?.price ?? null, change: row?.change ?? null, pct: row?.changePercent ?? null }, ext: null };
  const data = row?.session ?? null;
  // The venue's phase as this listing lives it: the night closes an index.
  const phase = effectivePhase(marketPhase(marketStatus), row?.symbol) as MarketPhase;
  // A status that names no market (a failed read) still splits an
  // after-hours move the row carries, but nothing a live tick alone suggests.
  const session = phase !== 'unknown' ? PHASE_SESSION[phase]
    : marketStatus != null && data?.lateTradingChangePercent != null ? 'post' : null;
  const { headline, ext } = splitSession(data, session, { livePrice, previousClose });
  if (!headline || !ext) return asIs;
  const label = shortLabels ? SESSION_LABEL[ext.type].short : SESSION_LABEL[ext.type].long;
  return { headline, ext: { ...ext, label } };
}

/**
 * Search for stocks by keyword (symbol or company name).
 * GET /api/v1/market-data/search/stocks
 */
/**
 * A ticker typed straight in, when the search has nothing better to offer.
 * Wide enough for the instrument forms the data providers take besides
 * equities: `EURUSD=X`, `ES=F`, `X:BTCUSD`, `I:SPX`.
 */
const TICKER_RE = /^[A-Za-z0-9.^=:-]{1,16}$/;

/** Every symbol field hands over the same shape: the display spelling
 *  (trimmed, uppercase, `.SH` for Shanghai), never blank. */
export function normalizeSymbolInput(raw: string): string | null {
  const sym = displaySpelling(raw);
  return sym ? sym : null;
}

/** The typed text as a ticker in its display spelling, or null when it reads as a company name.
 *  Tested after the fold, so a code typed through a Chinese IME (`６００５１９。ＳＨ`) reads as one. */
export function readTypedTicker(raw: string): string | null {
  const sym = displaySpelling(raw);
  return TICKER_RE.test(sym) ? sym : null;
}

/** Bare exchange codes and the providers' instrument forms, none of which a word takes.
 *  Four digits only with a leading zero (`0700`): any other four could be a year. */
const MARKED_TICKER_RE = /^(?:\d{5,6}|0\d{3}|[A-Z0-9]{1,10}=[XF]|\^[A-Z0-9]{1,10}|[A-Z]:[A-Z0-9]{2,14})$/;

/**
 * A typed ticker in a form no word takes, so it is one even when no search
 * confirms it: a known venue suffix (`600519.SH`, `0700.HK`), a bare exchange
 * code (`600519`), or an instrument form (`EURUSD=X`, `ES=F`, `^GSPC`,
 * `X:BTCUSD`). A plain one (`NVDA`, `DARK`) could as well be a word, and only
 * a search hit says which.
 */
export function readMarkedTicker(raw: string): string | null {
  const sym = readTypedTicker(raw);
  return sym && (venueLabelForSymbol(sym) || MARKED_TICKER_RE.test(sym)) ? sym : null;
}

export async function searchStocks(
  query: string,
  limit = 50,
  { signal }: { signal?: AbortSignal } = {},
): Promise<StockSearchResult> {
  if (!query || !query.trim()) {
    return { query: '', results: [], count: 0 };
  }
  try {
    const params = new URLSearchParams();
    params.append('query', query.trim());
    params.append('limit', String(Math.min(Math.max(1, limit), 100)));
    const { data } = await api.get('/api/v1/market-data/search/stocks', { params, signal });
    return data || { query: query.trim(), results: [], count: 0 };
  } catch (e: unknown) {
    const err = e as { name?: string; response?: { status?: number; data?: unknown }; message?: string };
    // An aborted search is the caller moving on, not a failure to report.
    if (err?.name === 'CanceledError' || err?.name === 'AbortError') throw e;
    console.error('Search stocks failed:', err?.response?.status, err?.response?.data, err?.message);
    return { query: query.trim(), results: [], count: 0 };
  }
}

/**
 * GET /api/v1/market-data/market-status
 * Returns { market, afterHours, earlyHours, overnight, serverTime, exchanges }
 */
export async function fetchMarketStatus({ signal }: { signal?: AbortSignal } = {}): Promise<MarketStatusData> {
  try {
    const { data } = await api.get('/api/v1/market-data/market-status', { signal });
    return data || {};
  } catch (e: unknown) {
    const err = e as { name?: string; message?: string };
    if (err?.name === 'CanceledError' || err?.name === 'AbortError') throw e;
    console.error('[API] fetchMarketStatus failed:', err?.message);
    return {};
  }
}

/**
 * The US session, one entry for every reader (the Dashboard, a stock's page,
 * the desktop menu bar). Each reader adds its own polling.
 */
export function marketStatusQuery() {
  // A plain object, not `queryOptions`: node-environment suites import this module, and react-query reads `window` on load.
  return {
    queryKey: queryKeys.marketStatus(),
    queryFn: ({ signal }: { signal: AbortSignal }) => fetchMarketStatus({ signal }),
    staleTime: 30_000,
  };
}

export type MarketPhase = 'open' | 'pre' | 'after' | 'overnight' | 'closed' | 'unknown';

/** Which US session the market status describes. */
export function marketPhase(status: MarketStatusData | null | undefined): MarketPhase {
  if (!status || !status.market) return 'unknown';
  // Overnight wins over the early and after-hours flags; whether those are
  // also set then is not settled. Every reader of the session goes through here.
  if (status.overnight) return 'overnight';
  if (status.earlyHours) return 'pre';
  if (status.afterHours) return 'after';
  if (status.market === 'open') return 'open';
  return 'closed';
}

const PHASE_KEY: Record<MarketPhase, string> = {
  open: 'menubar.market.open',
  pre: 'menubar.market.pre',
  after: 'menubar.market.after',
  overnight: 'menubar.market.overnight',
  closed: 'menubar.market.closed',
  unknown: 'menubar.market.unknown',
};

/** The locale key that names a session, for every surface that says it. */
export function marketPhaseKey(phase: MarketPhase): string {
  return PHASE_KEY[phase];
}
