/**
 * What the market cards and their panels read off a tool's artifact, as
 * `cardReaders` does for the base's cards; how a figure prints is
 * `marketWords`.
 */
import { resolveCurrency, isIndexListing, onUSTradeCalendar, quoteCurrency, quotePlaces, timezoneForSymbol, tradeDayChartSec, venueTradeDate, type ChartBar } from '@/lib/bars';
import { resolveDualName } from '@/lib/displayName';
import { sessionFields } from '@/lib/quotes/quoteAdapters';
import { sessionOfMarketStatus, splitSession } from '@/packs/finance/quotes/sessionSplit';
import { parseCalendarDay } from '@/lib/format';
import { asQuoteTier, hasFreshnessFields, isLiveRow, type FreshnessFields } from '@/lib/freshness';
import { dateStrInTz, utcMsToChartSec } from '@/lib/utils';
import type { Freshness } from '@/types/market';
import { percentMove } from '@/lib/priceMove';
import { finite, isRecord, record, records, text } from '@/pages/ChatAgent/components/charts/cardReaders';

/** Current artifacts store rates as fractions. Saved cards carry percentages. */
function asPercent(value: unknown): number | undefined {
  const fraction = finite(value);
  return fraction === undefined ? undefined : fraction * 100;
}

function instantMs(value: unknown): number | null {
  return typeof value === 'string' ? finite(Date.parse(value)) ?? null : null;
}

function strings(v: unknown): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : [];
}

const FRESHNESS_LABELS: ReadonlySet<unknown> = new Set<Freshness['label']>(['live', 'delayed', 'stale', 'incomplete', 'unknown']);

function isFreshness(v: unknown): v is Freshness {
  return isRecord(v) && FRESHNESS_LABELS.has(v.label) && typeof v.measured === 'boolean';
}

export const asFreshness = (v: unknown): Freshness | null => (isFreshness(v) ? v : null);

// ─── Market overview: indices and sectors ───────────────────────────

export interface MarketOverviewUnwrap {
  indicesArtifact: Record<string, unknown> | undefined;
  sectorsArtifact: Record<string, unknown> | undefined;
  hasIndices: boolean;
  hasSectors: boolean;
}

/** Adapt normalized rows to the index and sector cards also used by saved messages. */
export function unwrapMarketOverview(artifact: Record<string, unknown>): MarketOverviewUnwrap {
  const data = record(artifact.data);
  if (data) {
    const indices = records(data.indices);
    const sectors = records(data.sectors).filter((s) => finite(s.change_fraction) !== undefined);
    const entries = indices.map((row) => {
      const stats = record(row.stats);
      const freshness = record(row.freshness);
      return [row.symbol, {
        ...row,
        stats: stats && {
          ...stats,
          period_change_pct: asPercent(stats.period_change_fraction),
          volatility: asPercent(stats.volatility),
        },
        freshness: freshness && {
          ...freshness,
          expected_latest: instantMs(freshness.expected_latest),
          actual_latest: instantMs(freshness.actual_latest),
        },
      }];
    });
    return {
      indicesArtifact: { indices: Object.fromEntries(entries) },
      sectorsArtifact: {
        date: artifact.sector_date,
        in_progress: artifact.sectors_in_progress,
        sectors: sectors.map((s) => ({ sector: s.sector, changePercentage: asPercent(s.change_fraction) })),
      },
      hasIndices: indices.length > 0,
      hasSectors: sectors.length > 0,
    };
  }
  const indicesArtifact = record(artifact.indices);
  const sectorsArtifact = record(artifact.sectors);
  const indices = record(indicesArtifact?.indices);
  const sectors = sectorsArtifact?.sectors;
  return {
    indicesArtifact,
    sectorsArtifact,
    hasIndices: !!indices && Object.keys(indices).length > 0,
    hasSectors: Array.isArray(sectors) && sectors.length > 0,
  };
}

export interface IndexRow extends FreshnessFields {
  sym: string;
  name: string;
  last?: number;
  changePct?: number;
  source?: string;
  stats?: Record<string, unknown>;
  /** The bars the panel draws: intraday when the tool sent them, else daily. */
  bars: ChartBar[];
  /** The bars carry a time of day: an epoch, or a datetime rather than a day. */
  intraday: boolean;
  /** The session of the latest daily bar (`YYYY-MM-DD`), when the bars are daily. */
  day?: string;
}

export function indexRows(artifact: Record<string, unknown> | undefined): IndexRow[] {
  return Object.entries(record(artifact?.indices) ?? {}).map(([sym, raw]) => {
    const data = record(raw) ?? {};
    const ohlcv = records(data.ohlcv);
    const chartOhlcv = records(data.chart_ohlcv);
    const stats = record(data.stats);
    const rows = chartOhlcv.length ? chartOhlcv : ohlcv;
    const first = rows[0]?.time ?? rows[0]?.date;
    const lastDay = text(ohlcv.at(-1)?.date);
    return {
      sym,
      name: text(data.name) ?? sym,
      last: finite(ohlcv.at(-1)?.close),
      changePct: finite(stats?.period_change_pct),
      tier: asQuoteTier(data.tier),
      freshness: asFreshness(data.freshness),
      source: text(data.source),
      stats,
      bars: inTimeOrder(chartBars(rows, timezoneForSymbol(sym))),
      intraday: typeof first === 'number' || (typeof first === 'string' && (first.includes(' ') || first.includes('T'))),
      day: lastDay && /^\d{4}-\d{2}-\d{2}$/.test(lastDay) ? lastDay : undefined,
    };
  });
}

const SECTOR_ABBREVIATIONS: Record<string, string> = {
  'Information Technology': 'Info. Technology',
  'Consumer Discretionary': 'Cons. Discretionary',
  'Consumer Cyclical': 'Cons. Cyclical',
  'Consumer Defensive': 'Cons. Defensive',
  'Communication Services': 'Comm. Services',
  'Financial Services': 'Financial Svcs',
};

/** The sectors as `TermBars` draws them, best first. Under half a hundredth is
 *  no move: no bar, and an unsigned 0.00%. */
export function sectorRows(artifact: Record<string, unknown> | undefined): { label: string; value: number; text: string }[] {
  return records(artifact?.sectors)
    .map((s) => ({ name: text(s.sector) ?? 'N/A', value: finite(s.changePercentage) ?? 0 }))
    .sort((a, b) => b.value - a.value)
    .map(({ name, value }) => {
      const { dir, sign, size } = percentMove(value);
      return { label: SECTOR_ABBREVIATIONS[name] || name, value: dir === 'flat' ? 0 : value, text: `${sign}${size}` };
    });
}

/** A daily bar's day on its venue's calendar: a Shanghai or Hong Kong daily
 *  bar is stamped at local midnight, which is the previous afternoon in New
 *  York, and a US listing's (`usTradeDate`, lib/bars `onUSTradeCalendar`) may
 *  be stamped at 21:00 the evening before its trade date. */
export function barDay(bar: Record<string, unknown> | undefined, tz: string, usTradeDate = false): string {
  const val = bar?.time ?? bar?.date;
  if (typeof val === 'number') return usTradeDate ? venueTradeDate(val, tz) : dateStrInTz(val, tz);
  return typeof val === 'string' ? val.slice(0, 10) : '';
}

// ─── Price history ──────────────────────────────────────────────────

/**
 * A bar's time in chart seconds, the venue's wall clock written as UTC: an
 * epoch in ms through the venue's zone, a daily `YYYY-MM-DD` at its UTC
 * midnight (which `chartSecToDateStr` reads back as the same day), a
 * datetime the tool wrote in the venue's clock read as UTC, and one that
 * names its zone as the instant it is, through the venue's zone.
 */
function chartSeconds(raw: unknown, tz: string): number | undefined {
  if (typeof raw === 'number') return Number.isFinite(raw) ? utcMsToChartSec(raw, tz) : undefined;
  if (typeof raw !== 'string') return undefined;
  const day = parseCalendarDay(raw);
  if (day) return day.getTime() / 1000;
  const iso = raw.replace(' ', 'T');
  if (/(?:Z|[+-]\d{2}:?\d{2})$/.test(iso)) {
    const ms = Date.parse(iso);
    return Number.isFinite(ms) ? utcMsToChartSec(ms, tz) : undefined;
  }
  const ms = Date.parse(`${iso}Z`);
  return Number.isFinite(ms) ? Math.floor(ms / 1000) : undefined;
}

/** The bars a row list holds, in the order sent; one with no time or close is
 *  no bar. A US listing's daily bar (`usTradeDate`) sits at its trade date's
 *  midnight, however stamped. */
function chartBars(v: unknown, tz: string, usTradeDate = false): ChartBar[] {
  return records(v).flatMap((b): ChartBar[] => {
    const stamp = chartSeconds(b.time ?? b.date, tz);
    const time = usTradeDate && stamp != null ? tradeDayChartSec(stamp, tz) : stamp;
    const close = finite(b.close);
    if (time == null || close == null) return [];
    return [{
      time,
      open: finite(b.open) ?? close,
      high: finite(b.high) ?? close,
      low: finite(b.low) ?? close,
      close,
      volume: finite(b.volume) ?? 0,
    }];
  });
}

/** Bars as a chart takes them: in time order, one to a time (the first sent). */
function inTimeOrder(bars: ChartBar[]): ChartBar[] {
  return [...bars].sort((a, b) => a.time - b.time).filter((b, i, sorted) => i === 0 || b.time !== sorted[i - 1].time);
}

export interface StockPrices {
  symbol?: string;
  /** What the figures print in, or null for an index, whose level is points. */
  currency: string | null;
  /** Places its prices print up to (lib/bars `quotePlaces`), so a sub-dollar close keeps its digits. */
  places: number;
  /** The venue's zone, the clock every bar's time is written in. */
  tz: string;
  /** What `chartBars` are drawn at, as the bars API names it: `1day`, `1hour`. */
  interval: string;
  /** The daily bars that have a time and a close: the card's line. */
  days: ChartBar[];
  /** The daily series as sent, unread: the days the card and panel are dated
   *  by and the close their headline prints, which a bar still forming may
   *  not have yet. Null when no daily bar was sent. */
  sent: { first: string; mid: string; last: string; lastClose?: number } | null;
  /** The bars a chart draws, in time order: intraday when the tool sent them, else the daily ones. */
  chartBars: ChartBar[];
  /** The period's figures, as the tool's stats measure them. */
  changePct?: number;
  high?: number;
  low?: number;
  avgVolume?: number;
  /** The daily return's standard deviation, in percent. */
  volatility?: number;
  ma20?: number;
  ma50?: number;
  /** Measured freshness of the daily series, and who filled it. */
  freshness: Freshness | null;
  source?: string;
  /** The same for `chartBars`, which the tool may fill from another
   *  publisher at another delay: what the detail chart credits. */
  chartFreshness: Freshness | null;
  chartSource?: string;
}

export function readStockPrices(artifact: Record<string, unknown>): StockPrices {
  const symbol = text(artifact.symbol);
  const tz = timezoneForSymbol(symbol);
  const data = record(artifact.data);
  const stats = record(data?.stats ?? artifact.stats);
  const sentRows = records(data?.ohlcv ?? artifact.ohlcv);
  const usTradeDate = onUSTradeCalendar(symbol);
  const days = chartBars(sentRows, tz, usTradeDate);
  const intraday = chartBars(artifact.chart_ohlcv, tz);
  const interval = text(artifact.chart_interval) ?? 'daily';
  const lastClose = sentRows.length ? finite(sentRows[sentRows.length - 1].close) : undefined;
  return {
    symbol,
    // The tool stamps its currency; an older artifact falls back to the suffix.
    currency: quoteCurrency(text(artifact.price_currency), symbol),
    places: quotePlaces(symbol, { currency: text(artifact.price_currency), assetClass: text(artifact.asset_class), price: lastClose }),
    tz,
    // The tool says `daily` where the bars API says `1day`.
    interval: interval === 'daily' ? '1day' : interval,
    days,
    sent: sentRows.length
      ? {
        first: barDay(sentRows[0], tz, usTradeDate),
        mid: barDay(sentRows[Math.floor((sentRows.length - 1) / 2)], tz, usTradeDate),
        last: barDay(sentRows[sentRows.length - 1], tz, usTradeDate),
        lastClose,
      }
      : null,
    chartBars: inTimeOrder(intraday.length ? intraday : days),
    changePct: asPercent(stats?.period_change_fraction) ?? finite(stats?.period_change_pct),
    high: finite(stats?.period_high),
    low: finite(stats?.period_low),
    avgVolume: finite(stats?.avg_volume),
    volatility: data ? asPercent(stats?.volatility) : finite(stats?.volatility),
    ma20: finite(stats?.ma_20),
    ma50: finite(stats?.ma_50),
    freshness: asFreshness(artifact.freshness),
    source: text(artifact.source),
    // A chart drawn from the daily bars is described by theirs.
    chartFreshness: asFreshness(artifact.chart_freshness) ?? (intraday.length ? null : asFreshness(artifact.freshness)),
    chartSource: text(artifact.chart_source) ?? text(artifact.source),
  };
}

// ─── Quotes ─────────────────────────────────────────────────────────

export interface QuoteDisplay extends FreshnessFields {
  symbol: string;
  /** Local-first display name (贵州茅台 before Kweichow Moutai). */
  name?: string;
  /** The other spelling, shown only where it adds information. */
  secondaryName?: string;
  price?: number;
  change?: number;
  changePct?: number;
  low?: number;
  high?: number;
  open?: number;
  prevClose?: number;
  volume?: number;
  status?: string;
  /** Venue-local clock ('2026-07-14 15:32:05 HKT'), set only for non-US
   *  listings: the provider's print time when it gave one, else the time the
   *  row was retrieved. */
  asOfLocal?: string;
  /** True when `asOfLocal` is the print time, false when it is the retrieval clock. */
  printed: boolean;
  extPrice?: number;
  extChange?: number;
  extChangePct?: number;
  /** What the figures print in: the row's own code, or null for a
   *  pre-contract row, which prints bare as it always did, and for an index,
   *  whose level is points whatever its venue stamps. */
  currency: string | null;
  isIndex: boolean;
  /** Places its prices print at (lib/bars `quotePlaces`). */
  places: number;
}

/**
 * One unified snapshot (snake_case) as the cards read it. Overnight, during
 * pre- and after-hours, and once the venue has closed, the main price is the
 * last official close and the extended move splits onto the ext* fields
 * (`splitSession`, packs/finance/quotes), as the company overview's badge names that
 * price the last close. On the FMP fallback the extended fields are absent,
 * so the blended change shows.
 */
function quoteDisplay(q: Record<string, unknown>, retrievedAt?: number): QuoteDisplay {
  const status = text(q.market_status);
  const symbol = text(q.symbol) ?? '?';
  const dual = resolveDualName({ name: text(q.name), nameLocal: text(q.name_local), nameEn: text(q.name_en) }, symbol);
  const isIndex = isIndexListing(symbol, text(q.asset_class));
  const d: QuoteDisplay = {
    symbol,
    name: dual.named ? dual.primary : undefined,
    secondaryName: dual.secondary ?? undefined,
    low: finite(q.low),
    high: finite(q.high),
    open: finite(q.open),
    prevClose: finite(q.previous_close),
    volume: finite(q.volume),
    status,
    asOfLocal: text(q.as_of_local),
    printed: (finite(q.as_of) ?? 0) > 0,
    currency: isIndex ? null : (text(q.currency) ?? null),
    tier: asQuoteTier(q.tier),
    freshness: asFreshness(q.freshness),
    isIndex,
    places: quotePlaces(symbol, {
      currency: text(q.currency),
      assetClass: text(q.asset_class),
      price: finite(q.previous_close) ?? finite(q.price),
    }),
  };
  // Out of the regular session the last official close leads and the
  // session's move splits off it (a closed venue's last trade is the
  // evening's); a row with no close to name keeps its own figures.
  // The quote's own time, not the reader's clock, says whether its last trade
  // was tonight's, so a saved card reads the same on any later day.
  const { headline, ext } = splitSession(sessionFields(q), sessionOfMarketStatus(status), {
    dayChange: { change: finite(q.change) ?? null, pct: finite(q.change_percent) ?? null },
    now: finite(q.as_of) ?? retrievedAt ?? Date.now(),
  });
  if (headline) {
    d.price = headline.price;
    d.change = headline.change ?? undefined;
    d.changePct = headline.pct ?? undefined;
    if (ext && ext.price !== headline.price) {
      d.extPrice = ext.price;
      d.extChange = ext.change ?? undefined;
      d.extChangePct = ext.pct;
    }
  } else {
    d.price = finite(q.last_trade_price) ?? finite(q.price);
    d.change = finite(q.change);
    d.changePct = finite(q.change_percent);
  }
  return d;
}

export interface Quotes {
  displays: QuoteDisplay[];
  /** The block's time in the clock its rows share; a mixed block has none. */
  asOf?: string;
  asOfTs?: number;
  /** Every row is live, so the block may say so. */
  allLive: boolean;
}

export function readQuotes(artifact: Record<string, unknown>): Quotes {
  const retrievedAt = finite(artifact.as_of_ts);
  const displays = records(artifact.quotes).map((q) => quoteDisplay(q, retrievedAt));
  // "Live Quotes" is a claim, so make it only when every row supports it. A
  // pre-contract artifact carries no freshness at all and keeps the old
  // heading; anything else has to earn it row by row.
  const anyFreshness = displays.some(hasFreshnessFields);
  const allLive =
    !anyFreshness ||
    (artifact.all_realtime !== false && displays.every((d) => !hasFreshnessFields(d) || isLiveRow(d)));
  return { displays, asOf: text(artifact.as_of), asOfTs: retrievedAt, allLive };
}

// ─── Options chains and movers ──────────────────────────────────────

export type OptionType = 'call' | 'put';

export interface OptionRow {
  /** The OCC ticker, `O:NVDA261026C00120000`. */
  ticker: string;
  type?: OptionType;
  strike?: number;
  /** `YYYY-MM-DD`. */
  expiry?: string;
  /** The session's figures; a chain saved before the artifact carried them has none. */
  last?: number;
  change?: number;
  changePct?: number;
  volume?: number;
  low?: number;
  high?: number;
  /** Not traded in the session the feed has reached: the figures are from `updated`'s day. */
  stale: boolean;
  /** When the feed showed the session's last print, exchange-local `YYYY-MM-DD HH:MM:SS`. */
  updated?: string;
}

export interface OptionsChain {
  underlying?: string;
  rows: OptionRow[];
  currency: string | null;
  status?: string;
  asOfTs?: number;
  /** Each type present, calls first. */
  types: OptionType[];
  /** Each expiry present, soonest first. */
  expiries: string[];
  failed: boolean;
}

const asOptionType = (v: unknown): OptionType | undefined => (v === 'call' || v === 'put' ? v : undefined);

/** The rows of a `get_options_chain` artifact, in either shape it has had. */
export function readOptionsChain(artifact: Record<string, unknown>, toolArgs?: Record<string, unknown>): OptionsChain {
  const raw = records(artifact.data ?? artifact.results);
  const rows = raw.map((c): OptionRow => {
    const session = record(c.session);
    return {
      ticker: text(c.symbol ?? c.ticker) ?? '',
      type: asOptionType(c.contract_type) ?? asOptionType(artifact.contract_type),
      strike: finite(c.strike_price),
      expiry: text(c.expiration_date),
      last: finite(session?.close),
      change: finite(session?.change),
      changePct: asPercent(session?.change_fraction) ?? finite(session?.change_percent),
      volume: finite(session?.volume),
      low: finite(session?.low),
      high: finite(session?.high),
      stale: session?.stale === true,
      updated: text(session?.last_updated)?.replace('T', ' '),
    };
  });
  const underlying = text(artifact.underlying) ?? text(raw[0]?.underlying_ticker) ?? text(toolArgs?.symbol ?? toolArgs?.underlying)?.toUpperCase();
  return {
    underlying,
    rows,
    currency: resolveCurrency(text(artifact.currency), underlying),
    status: text(artifact.market_status),
    asOfTs: finite(artifact.as_of_ts),
    types: (['call', 'put'] as const).filter((type) => rows.some((r) => r.type === type)),
    expiries: [...new Set(rows.map((r) => r.expiry).filter((e): e is string => !!e))].sort(),
    failed: typeof artifact.error === 'string',
  };
}

export interface MoverRow {
  symbol: string;
  name?: string;
  price?: number;
  change?: number;
  changePct?: number;
  volume?: number;
  currency: string | null;
}

export interface MarketMovers {
  direction: 'gainers' | 'losers' | null;
  rows: MoverRow[];
  asOfTs?: number;
  failed: boolean;
}

/**
 * The rows of a `get_market_movers` artifact. A thread saved before the tool
 * shaped its rows holds the vendor's own: the price is the last trade, else the
 * day's close, and the volume is the day's.
 */
export function readMarketMovers(artifact: Record<string, unknown>, toolArgs?: Record<string, unknown>): MarketMovers {
  const rows = records(artifact.data ?? artifact.results).map((s): MoverRow => {
    const day = record(s.day);
    const trade = record(s.last_trade ?? s.lastTrade);
    const symbol = text(s.symbol) ?? text(s.ticker) ?? '';
    return {
      symbol,
      name: text(s.name) ?? text(s.company_name ?? s.companyName),
      price: finite(s.price) ?? finite(trade?.price) ?? finite(trade?.p) ?? finite(day?.close) ?? finite(day?.c),
      change: finite(s.change) ?? finite(s.todaysChange),
      changePct: asPercent(s.change_fraction) ?? finite(s.change_percent) ?? finite(s.todaysChangePerc) ?? finite(s.changesPercentage),
      volume: finite(s.volume) ?? finite(day?.volume) ?? finite(day?.v),
      currency: resolveCurrency(text(s.currency), symbol),
    };
  });
  const direction = artifact.direction ?? toolArgs?.direction;
  return {
    direction: direction === 'gainers' || direction === 'losers' ? direction : null,
    rows,
    asOfTs: finite(artifact.as_of_ts),
    failed: typeof artifact.error === 'string',
  };
}

// ─── Screens ────────────────────────────────────────────────────────

export interface ScreenerRow {
  symbol?: string;
  name?: string;
  price?: number;
  marketCap?: number;
  /** Percent, as the producer prints it (yfinance's regularMarketChangePercent);
   *  FMP's screen sends none. */
  changePct?: number;
  volume?: number;
  beta?: number;
  dividend?: number;
  sector?: string;
  industry?: string;
  exchange?: string;
  country?: string;
  /** Null for a listing on a venue the producer does not know: its figures
   *  print with no currency rather than as dollars. */
  currency: string | null;
}

export interface Screen {
  rows: ScreenerRow[];
  /** The producer's filter names, a threshold with its operator (`Mkt Cap >`). */
  filters: Array<[name: string, value: unknown]>;
  /** Every match, of which `rows` are the first. */
  count: number;
}

export function readScreener(artifact: Record<string, unknown>): Screen {
  return {
    rows: records(artifact.data ?? artifact.results).map((s): ScreenerRow => {
      const symbol = text(s.symbol);
      return {
        symbol,
        name: text(s.company_name ?? s.companyName),
        price: finite(s.price),
        marketCap: finite(s.market_cap ?? s.marketCap),
        changePct: asPercent(s.change_fraction) ?? finite(s.change),
        volume: finite(s.volume),
        beta: finite(s.beta),
        dividend: finite(s.last_annual_dividend ?? s.lastAnnualDividend),
        sector: text(s.sector),
        industry: text(s.industry),
        exchange: text(s.exchange_short_name ?? s.exchangeShortName),
        country: text(s.country),
        // A screen can mix venues, so money resolves per row. The producer names
        // each row's currency, null for an unknown venue; a row saved before it
        // did reads its symbol's suffix.
        currency: 'currency' in s ? (text(s.currency) ?? null) : resolveCurrency(null, symbol),
      };
    }),
    filters: Object.entries(record(artifact.filters) ?? {}),
    count: finite(artifact.count) ?? 0,
  };
}

// ─── Company overview ───────────────────────────────────────────────

export const RATING_KEYS = ['strongBuy', 'buy', 'hold', 'sell', 'strongSell'] as const;

/** Each analyst rating's count, strongest buy first, a missing one as none. */
export function ratingCounts(ratings: Record<string, unknown>): Array<{ key: (typeof RATING_KEYS)[number]; value: number }> {
  return RATING_KEYS.map((key) => ({ key, value: (ratings[key] as number) || 0 }));
}

// ─── Filings ────────────────────────────────────────────────────────

export interface CurrentReport {
  filingDate?: string;
  /** `Item 2.02`, with each one's description where the artifact carries it. */
  items: string[];
  descs: string[];
  pressRelease: boolean;
  /** The filing on EDGAR. */
  sourceUrl?: string;
}

export type SecFiling =
  | {
      kind: '8-K';
      symbol?: string;
      /** Every filing in the window, of which `filings` are the first. */
      count: number;
      days?: number;
      filings: CurrentReport[];
    }
  | {
      kind: 'periodic';
      symbol?: string;
      /** `10-K`, `10-Q`. */
      form?: string;
      filingDate?: string;
      periodEnd?: string;
      cik?: string;
      sections?: number;
      recent8Ks?: number;
      sourceUrl?: string;
      earningsCall: boolean;
    };

export function readSecFiling(artifact: Record<string, unknown>): SecFiling | null {
  if (artifact.type !== 'sec_filing') return null;
  const symbol = text(artifact.symbol);
  if (artifact.filing_type === '8-K') {
    const filings = records(artifact.filings).map((f): CurrentReport => ({
      filingDate: text(f.filing_date),
      items: strings(f.items),
      // Older artifacts carry the numbers alone.
      descs: strings(f.items_desc),
      pressRelease: !!f.has_press_release,
      sourceUrl: text(f.source_url),
    }));
    return { kind: '8-K', symbol, count: finite(artifact.filing_count) ?? filings.length, days: finite(artifact.days_range), filings };
  }
  return {
    kind: 'periodic',
    symbol,
    form: text(artifact.filing_type),
    filingDate: text(artifact.filing_date),
    periodEnd: text(artifact.period_end),
    cik: text(artifact.cik),
    sections: finite(artifact.sections_extracted),
    recent8Ks: finite(artifact.recent_8k_count),
    sourceUrl: text(artifact.source_url),
    earningsCall: !!artifact.has_earnings_call,
  };
}
