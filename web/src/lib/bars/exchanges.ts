/**
 * One exchange-suffix table for the chart layer — the single source for
 * "what currency does this ticker list in", "is this a US equity", "what
 * timezone does its venue trade in", and "what are its regular hours".
 *
 * Keyed by the ticker's exchange suffix (the part after the last dot,
 * uppercased). `foreign` is true for any non-US listing; `currency` is its
 * listing currency, used only as the legacy fallback when the backend didn't
 * send a `price_currency` on the wire; `tz` is the venue's IANA timezone,
 * used to render chart times in market-local wall clock.
 *
 * Mirrors the backend's suffix registry (`libs/market-protocol/market_protocol/symbology.py`
 * `_MICS`) — keep the two in sync when adding venues.
 */

export interface ExchangeInfo {
  /** ISO listing currency. */
  currency: string;
  /** True for non-US exchanges (drives `isUSEquity`). */
  foreign: boolean;
  /** IANA timezone of the listing venue (drives market-local chart display). */
  tz: string;
  /** Regular trading hours; absent where none are listed, so every bar counts. */
  hours?: SessionHours;
  /** Short venue name prefixed to a status badge (`HK Closed`); index
   *  families carry none. */
  label?: string;
  /** The suffix this one is shown as. Shanghai has two spellings and both are
   *  accepted, but `.SH` is the one stored, compared and shown (the backend's
   *  `display_spelling`). */
  displayAs?: string;
  /** Places between the venue's quote unit and its currency's major unit:
   *  London quotes in pence, which the backend serves in pounds. */
  minorUnitPlaces?: number;
  /** Code prefix that marks an index on this venue. CN code ranges are
   *  partitioned by instrument type, so the code alone names the class
   *  (the backend's `_CN_INDEX_PREFIXES`). */
  indexCodePrefix?: string;
  /** Digits a numeric code is written at. HKEX codes are typed with and
   *  without leading zeros (700, 00700) and all name one listing, so they
   *  collapse to this width (the backend's `_venue_code`). */
  codeWidth?: number;
  /** Its row of {@link CODE_CURRENCY}. */
  codeCurrency?: CodeCurrency;
}

/**
 * Regular hours as minute-of-day spans in the venue's wall clock, the close
 * being the time stamped on the closing print. A lunch break is the gap
 * between two spans.
 */
export type SessionHours = readonly (readonly [open: number, close: number])[];

/** Venue timezone for US listings and the fallback for anything unknown. */
export const US_MARKET_TZ = 'America/New_York';
/** Regular hours for US listings and the fallback for anything unknown, like {@link US_MARKET_TZ}. */
export const US_MARKET_HOURS: SessionHours = [[570, 960]];

const TORONTO_HOURS: SessionHours = [[570, 960]];
const CN_HOURS: SessionHours = [[570, 690], [780, 900]];
const HK_HOURS: SessionHours = [[570, 720], [780, 960]];
const TOKYO_HOURS: SessionHours = [[540, 690], [750, 930]];
const LONDON_HOURS: SessionHours = [[480, 990]];
/** Xetra and Euronext (Paris, Amsterdam, Milan), and Madrid: 09:00 to the 17:30 closing auction. */
const EU_HOURS: SessionHours = [[540, 1050]];
const KOREA_HOURS: SessionHours = [[540, 930]];
const TAIWAN_HOURS: SessionHours = [[540, 810]];
const INDIA_HOURS: SessionHours = [[555, 930]];

type CodeCurrency = readonly (readonly [first: number, last: number, currency: string])[];

/** Code ranges, both ends included, that trade in another currency than their
 *  venue's (the backend's `_CODE_CURRENCY`): B-shares, and HKEX's US dollar
 *  and renminbi counters. */
export const CODE_CURRENCY = {
  SH: [[900000, 900999, 'USD']],
  SZ: [[200000, 200999, 'HKD']],
  HK: [
    [9000, 9599, 'USD'],
    [9700, 9849, 'USD'],
    [10900, 10999, 'USD'],
    [41500, 41599, 'USD'],
    [80000, 89999, 'CNY'],
  ],
} satisfies Record<string, CodeCurrency>;

const EXCHANGE_SUFFIXES: Record<string, ExchangeInfo> = {
  L: { currency: 'GBP', foreign: true, tz: 'Europe/London', hours: LONDON_HOURS, label: 'LON', minorUnitPlaces: 2 }, // London
  HK: { currency: 'HKD', foreign: true, tz: 'Asia/Hong_Kong', hours: HK_HOURS, label: 'HK', codeWidth: 4, codeCurrency: CODE_CURRENCY.HK }, // Hong Kong
  T: { currency: 'JPY', foreign: true, tz: 'Asia/Tokyo', hours: TOKYO_HOURS, label: 'TYO' }, // Tokyo
  TO: { currency: 'CAD', foreign: true, tz: 'America/Toronto', hours: TORONTO_HOURS, label: 'TSX' }, // Toronto
  PA: { currency: 'EUR', foreign: true, tz: 'Europe/Paris', hours: EU_HOURS, label: 'PAR' }, // Paris
  DE: { currency: 'EUR', foreign: true, tz: 'Europe/Berlin', hours: EU_HOURS, label: 'XETRA' }, // Xetra / Frankfurt
  AS: { currency: 'EUR', foreign: true, tz: 'Europe/Amsterdam', hours: EU_HOURS, label: 'AMS' }, // Amsterdam
  MI: { currency: 'EUR', foreign: true, tz: 'Europe/Rome', hours: EU_HOURS, label: 'MIL' }, // Milan
  MC: { currency: 'EUR', foreign: true, tz: 'Europe/Madrid', hours: EU_HOURS, label: 'BME' }, // Madrid
  SW: { currency: 'CHF', foreign: true, tz: 'Europe/Zurich', label: 'SIX' }, // Switzerland (SIX)
  SS: { currency: 'CNY', foreign: true, tz: 'Asia/Shanghai', hours: CN_HOURS, label: 'SH', displayAs: 'SH', indexCodePrefix: '000', codeCurrency: CODE_CURRENCY.SH }, // Shanghai (vendor spelling, still accepted)
  SH: { currency: 'CNY', foreign: true, tz: 'Asia/Shanghai', hours: CN_HOURS, label: 'SH', indexCodePrefix: '000', codeCurrency: CODE_CURRENCY.SH }, // Shanghai
  SZ: { currency: 'CNY', foreign: true, tz: 'Asia/Shanghai', hours: CN_HOURS, label: 'SZ', indexCodePrefix: '399', codeCurrency: CODE_CURRENCY.SZ }, // Shenzhen
  BJ: { currency: 'CNY', foreign: true, tz: 'Asia/Shanghai', hours: CN_HOURS, label: 'BJ', indexCodePrefix: '899' }, // Beijing (BSE)
  KS: { currency: 'KRW', foreign: true, tz: 'Asia/Seoul', hours: KOREA_HOURS, label: 'KRX' }, // Korea (KOSPI)
  KQ: { currency: 'KRW', foreign: true, tz: 'Asia/Seoul', hours: KOREA_HOURS, label: 'KOSDAQ' }, // Korea (KOSDAQ)
  TW: { currency: 'TWD', foreign: true, tz: 'Asia/Taipei', hours: TAIWAN_HOURS, label: 'TWSE' }, // Taiwan
  SI: { currency: 'SGD', foreign: true, tz: 'Asia/Singapore', label: 'SGX' }, // Singapore
  BO: { currency: 'INR', foreign: true, tz: 'Asia/Kolkata', hours: INDIA_HOURS, label: 'BSE' }, // Bombay (BSE)
  NS: { currency: 'INR', foreign: true, tz: 'Asia/Kolkata', hours: INDIA_HOURS, label: 'NSE' }, // India (NSE)
  AX: { currency: 'AUD', foreign: true, tz: 'Australia/Sydney', label: 'ASX' }, // Australia (ASX)
};

/**
 * Caret-spelled index families that do not trade in New York. Mirrors the
 * backend's `_INDEX_FAMILIES` home venues (`symbology.py`): the family's home venue
 * decides its clock and its quote currency. Venue-listed indices
 * (`000001.SH`) resolve through the suffix table like any other listing.
 */
const INDEX_FAMILIES: Record<string, ExchangeInfo> = {
  HSI: { currency: 'HKD', foreign: true, tz: 'Asia/Hong_Kong', hours: HK_HOURS },
  HSCE: { currency: 'HKD', foreign: true, tz: 'Asia/Hong_Kong', hours: HK_HOURS },
  HSTECH: { currency: 'HKD', foreign: true, tz: 'Asia/Hong_Kong', hours: HK_HOURS },
  N225: { currency: 'JPY', foreign: true, tz: 'Asia/Tokyo', hours: TOKYO_HOURS },
  FTSE: { currency: 'GBP', foreign: true, tz: 'Europe/London', hours: LONDON_HOURS },
  GDAXI: { currency: 'EUR', foreign: true, tz: 'Europe/Berlin', hours: EU_HOURS },
  STOXX50E: { currency: 'EUR', foreign: true, tz: 'Europe/Berlin' },
  FCHI: { currency: 'EUR', foreign: true, tz: 'Europe/Paris', hours: EU_HOURS },
  TWII: { currency: 'TWD', foreign: true, tz: 'Asia/Taipei', hours: TAIWAN_HOURS },
  KS11: { currency: 'KRW', foreign: true, tz: 'Asia/Seoul', hours: KOREA_HOURS },
  NSEI: { currency: 'INR', foreign: true, tz: 'Asia/Kolkata', hours: INDIA_HOURS },
  BSESN: { currency: 'INR', foreign: true, tz: 'Asia/Kolkata', hours: INDIA_HOURS },
  AXJO: { currency: 'AUD', foreign: true, tz: 'Australia/Sydney' },
};

/**
 * FMP's commodity codes: futures spelled like US tickers, clocked in New York
 * and trading hours of their own, so every bar counts and none is pre-market
 * or after-hours. A code ending in USX is quoted in US cents, which the
 * backend serves in dollars. Mirrors the futures rows of
 * `libs/market-protocol/market_protocol/instruments.yaml`.
 */
export const COMMODITY_CODES: readonly string[] = `
    CLUSD BZUSD NGUSD RBUSD HOUSD GCUSD MGCUSD SIUSD SILUSD HGUSD ALIUSD PLUSD PAUSD
    ZCUSX ZSUSX ZMUSD ZLUSX KEUSX ZOUSX ZRUSD KCUSX SBUSX CCUSD CTUSX OJUSX LBUSD DCUSD
    LEUSX GFUSX HEUSX ESUSD NQUSD YMUSD RTYUSD ZBUSD ZNUSD ZFUSD ZTUSD ZQUSD DXUSD
  `.trim().split(/\s+/);
const COMMODITIES: Record<string, ExchangeInfo> = Object.fromEntries(
  COMMODITY_CODES.map((code) => [
    code,
    { currency: 'USD', foreign: true, tz: US_MARKET_TZ, ...(code.endsWith('USX') ? { minorUnitPlaces: 2 } : {}) },
  ]),
);

/** Whether a symbol is one of {@link COMMODITY_CODES}. */
export function isCommodity(symbol: string | null | undefined): boolean {
  return !!symbol && Object.hasOwn(COMMODITIES, symbol.trim().toUpperCase());
}

/**
 * A venue-less index family spelled with a caret (`^GSPC`). This is a spelling
 * question, not an asset-class one: it picks the index endpoints, which read
 * the bare family name, while a venue-listed index (`000300.SH`) is served by
 * the stock endpoints like any listing, since the backend routes it by the
 * instrument it resolves to. "Is this an index" is {@link isIndexListing}.
 */
export function isIndexFamilySpelling(symbol: string | null | undefined): boolean {
  return !!symbol && symbol.trim().startsWith('^');
}

/** Split a ticker on its venue suffix, or null when it has no known one. */
function splitVenueSuffix(symbol: string): { stem: string; info: ExchangeInfo } | null {
  const s = symbol.trim().toUpperCase();
  const dotIdx = s.lastIndexOf('.');
  if (dotIdx === -1) return null;
  const info = EXCHANGE_SUFFIXES[s.slice(dotIdx + 1)];
  return info ? { stem: s.slice(0, dotIdx), info } : null;
}

/** Look up the exchange info for a ticker's suffix, or null when it has none. */
function exchangeInfoForSymbol(symbol: string): ExchangeInfo | null {
  if (isIndexFamilySpelling(symbol)) return INDEX_FAMILIES[symbol.trim().slice(1).toUpperCase()] ?? null;
  return splitVenueSuffix(symbol)?.info ?? COMMODITIES[symbol.trim().toUpperCase()] ?? null;
}

/**
 * A US class share's stem and class in either spelling (`BRK.B`, `BRK-B`),
 * or null. Only these classes read so: a lone letter after a dot names a venue
 * elsewhere (`SAP.F` is Frankfurt).
 */
export function usClassShare(symbol: string): [string, string] | null {
  const share = /^([A-Z]+)[.-]([ABC])$/.exec(symbol);
  return share ? [share[1], share[2]] : null;
}

/**
 * The spelling a symbol is stored, compared and shown in: trimmed, uppercased,
 * and with its venue suffix and code in our form (`600519.ss` becomes
 * `600519.SH`, `700.HK` becomes `0700.HK`, `BRK.B` becomes `BRK-B`). Mirrors the backend's
 * `display_spelling`, so applying it where a symbol enters the page means
 * every key built from it matches the server's. A Chinese IME's full-width
 * forms fold first, and its ideographic full stop reads as a dot.
 */
export function displaySpelling(symbol: string): string {
  const s = symbol.normalize('NFKC').replace(/。/g, '.').trim().toUpperCase();
  const venue = splitVenueSuffix(s);
  if (!venue) {
    const share = usClassShare(s);
    return share ? share.join('-') : s;
  }
  const { stem, info } = venue;
  const code =
    info.codeWidth && /^\d+$/.test(stem)
      ? (stem.replace(/^0+/, '') || '0').padStart(info.codeWidth, '0')
      : stem;
  return `${code}.${info.displayAs ?? s.slice(s.lastIndexOf('.') + 1)}`;
}

/**
 * Whether a listing quotes a level in points rather than a price. The wire's
 * asset class decides when the row carries one; otherwise a caret family is an
 * index, and so is a CN code in its venue's index range (`000300.SH`,
 * `399001.SZ`), which the code alone settles.
 */
export function isIndexListing(symbol: string | null | undefined, assetClass?: string | null): boolean {
  if (assetClass) return assetClass === 'index';
  if (!symbol) return false;
  if (isIndexFamilySpelling(symbol)) return true;
  const venue = splitVenueSuffix(symbol);
  const prefix = venue?.info.indexCodePrefix;
  return !!venue && !!prefix && /^\d+$/.test(venue.stem) && venue.stem.startsWith(prefix);
}

/** The currency of a code range priced apart from its venue, or null. */
function codeRangeCurrency(symbol: string): string | null {
  if (isIndexFamilySpelling(symbol)) return null;
  const venue = splitVenueSuffix(symbol);
  if (!venue || !/^\d+$/.test(venue.stem)) return null;
  const code = Number(venue.stem);
  return venue.info.codeCurrency?.find(([first, last]) => code >= first && code <= last)?.[2] ?? null;
}

/**
 * Infer listing currency from a ticker's exchange suffix: USD for a US
 * listing (`.US` names the US venue, as the backend reads it), null for a
 * suffix no venue here names (`PETR4.SA`). That listing is
 * on the backend's unknown venue, whose currency is unknown, so its figures
 * print with none rather than as dollars.
 */
export function currencyForSymbol(symbol?: string | null): string | null {
  if (!symbol) return 'USD';
  const info = exchangeInfoForSymbol(symbol);
  if (info) return codeRangeCurrency(symbol) ?? info.currency;
  const s = symbol.trim().toUpperCase().replace(/\.US$/, '');
  return s.includes('.') && !isIndexFamilySpelling(s) && !usClassShare(s) ? null : 'USD';
}

/** Places a price carries past its currency's minor unit where the listing is
 *  quoted in that unit: pence on London, cents for corn (`ZCUSX`). */
export function minorUnitPlacesForSymbol(symbol?: string | null): number {
  if (!symbol) return 0;
  return exchangeInfoForSymbol(symbol)?.minorUnitPlaces ?? 0;
}

/** Short venue name for a ticker's listing (`HK`, `SH`, `LON`), or null for
 *  US listings, index families and unknown suffixes. */
export function venueLabelForSymbol(symbol?: string | null): string | null {
  if (!symbol) return null;
  return exchangeInfoForSymbol(symbol)?.label ?? null;
}

/**
 * Venue IANA timezone for a ticker, inferred from its exchange suffix.
 * US listings, indexes, and anything unrecognized fall back to ET
 * ({@link US_MARKET_TZ}). Every epoch→chart-time conversion for a symbol MUST
 * go through this so all data paths (initial load, delta poll, WS ticks)
 * agree on the encoding — mixed timezones break merge-by-time silently.
 */
export function timezoneForSymbol(symbol?: string | null): string {
  if (!symbol) return US_MARKET_TZ;
  return exchangeInfoForSymbol(symbol)?.tz ?? US_MARKET_TZ;
}

/**
 * A ticker's venue's regular hours, resolved as {@link timezoneForSymbol}
 * resolves its clock: US listings, indexes, and anything unrecognized read
 * {@link US_MARKET_HOURS}. Null for a listed venue with no hours here, whose
 * every bar counts.
 */
export function regularHoursForSymbol(symbol?: string | null): SessionHours | null {
  const info = symbol ? exchangeInfoForSymbol(symbol) : null;
  return info ? (info.hours ?? null) : US_MARKET_HOURS;
}

/** The currency a row is quoted in: its own code when the wire carried one,
 *  else the listing currency its symbol's venue implies. */
export function resolveCurrency(code: string | null | undefined, symbol: string | null | undefined): string | null {
  return code || currencyForSymbol(symbol);
}

/** The currency to print a row's figures in, or null for an index, whose level
 *  is points and prints with no currency symbol. */
export function quoteCurrency(
  code: string | null | undefined,
  symbol: string | null | undefined,
  assetClass?: string | null,
): string | null {
  return isIndexListing(symbol, assetClass) ? null : resolveCurrency(code, symbol);
}

/** Returns true for US-listed equities (not indexes, foreign stocks or commodities). */
export function isUSEquity(sym: string | null | undefined): boolean {
  if (!sym) return true;
  if (isIndexListing(sym)) return false;
  const info = exchangeInfoForSymbol(sym);
  // No suffix, or a suffix we don't recognize as foreign → treat as US.
  return info ? !info.foreign : true;
}

/** Exchange suffixes that denote a foreign (non-US) listing — derived from the
 *  table above. Kept for back-compat with callers that want the raw set. */
export const FOREIGN_EXCHANGES: ReadonlySet<string> = new Set(
  Object.entries(EXCHANGE_SUFFIXES)
    .filter(([, info]) => info.foreign)
    .map(([suffix]) => suffix),
);
