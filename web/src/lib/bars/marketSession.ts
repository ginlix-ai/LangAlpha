/**
 * The market-session presentation model.
 *
 * "What does the price on screen represent right now?" used to be answered
 * four different ways (client ET clock, bar-date arithmetic, server phase,
 * WS liveness), each feeding a different surface — every mismatch between two
 * of them was a shipped bug (live-styled closed venues, after-hours prices
 * folded into daily candles, sticky price-line labels). This module is the
 * single derivation all of those surfaces consume:
 *
 * - the server's calendar-derived `market_phase` is the venue authority;
 * - the head bar's timestamp keeps the extended-hours label data-driven (the
 *   label matches the bar on screen, not the wall clock);
 * - WS liveness only ever upgrades the badge — it never overrides the phase.
 *
 * `deriveMarketSession` is pure; every consumer decision is a table test.
 */
import { isCommodity, isUSEquity, timezoneForSymbol, US_MARKET_HOURS, US_MARKET_TZ } from './exchanges';
import { chartSecToDateStr, dateStrInTz, utcMsToChartSec } from '@/lib/utils';

export type ExtendedHoursType = 'pre' | 'post' | 'overnight';

/** US intervals that render pre/post/overnight extended-hours data. */
export const EXTENDED_HOURS_INTERVALS = new Set(['1min', '5min', '15min', '30min', '1hour']);

const [US_OPEN, US_CLOSE] = US_MARKET_HOURS[0];
/**
 * The US session clock, minutes from midnight New York: pre-market opens at
 * 04:00, the regular session runs 09:30 to 16:00, after-hours ends at 20:00
 * and the overnight session opens at 21:00 and runs to the next 04:00.
 */
export const US_SESSION_BOUNDS = {
  preOpen: 4 * 60,
  open: US_OPEN,
  close: US_CLOSE,
  postEnd: 20 * 60,
  overnightOpen: 21 * 60,
} as const;
const { preOpen: US_PRE_OPEN, postEnd: US_POST_END } = US_SESSION_BOUNDS;
const DAY_SEC = 86_400;

/**
 * Classify a chart timestamp (venue wall-clock seconds, fake-UTC encoding)
 * against the US sessions: 'overnight' from 20:00 to before 04:00 (it trades
 * 21:00 to 04:00; 20:00 to 21:00 is dark and prints nothing), 'pre' from
 * 04:00 to 09:30, 'post' from 16:00 to 20:00, null inside regular hours. Only
 * meaningful for US-listed equities — other venues have no upstream
 * extended-hours data.
 */
export function getExtendedHoursType(timeSec: number): ExtendedHoursType | null {
  const d = new Date(timeSec * 1000);
  const mins = d.getUTCHours() * 60 + d.getUTCMinutes();
  if (mins < US_PRE_OPEN || mins >= US_POST_END) return 'overnight';
  if (mins < US_OPEN) return 'pre';
  if (mins >= US_CLOSE) return 'post';
  return null;
}

/**
 * The trade date an instant (Unix ms) belongs to on a venue's calendar: a
 * New York listing's rolls at the overnight open ({@link usTradeDateOfChartSec}),
 * any other venue's is its local date. A request for "today's" bars asks for
 * this date, since the data vendor selects intraday bars by trade date.
 * `usTradeDate` false keeps the calendar date for a symbol whose clock only
 * falls back to New York ({@link onUSTradeCalendar}): its day does not turn at 20:00.
 */
export function venueTradeDate(at: number | Date, tz: string, usTradeDate = true): string {
  const ms = typeof at === 'number' ? at : at.getTime();
  return usTradeDate && tz === US_MARKET_TZ ? usTradeDateOfChartSec(utcMsToChartSec(ms, tz)) : dateStrInTz(ms, tz);
}

/**
 * The trade date a chart timestamp (venue wall clock as fake UTC) belongs to
 * on its venue's calendar: what a request for that bar's day asks for. A New
 * York bar from 20:00 on belongs to the next day; any other venue's bar, and
 * with `usTradeDate` false a symbol only clocked in New York, to its own date.
 */
export function venueTradeDateOfChartSec(timeSec: number, tz: string, usTradeDate = true): string {
  return usTradeDate && tz === US_MARKET_TZ ? usTradeDateOfChartSec(timeSec) : chartSecToDateStr(timeSec);
}

/**
 * The US trade date a chart timestamp belongs to, `YYYY-MM-DD`. A trade date
 * is named for the day it ends: its overnight session opens at 21:00 the
 * evening before, so a print from 20:00 on counts toward the next day. The
 * hour from 20:00 and an evening with no session (a Friday, a holiday's eve)
 * print nothing, so turning the day there without a calendar files no bar
 * wrongly and only asks a request for a day that is still empty.
 */
export function usTradeDateOfChartSec(timeSec: number): string {
  const mins = Math.floor((((timeSec % DAY_SEC) + DAY_SEC) % DAY_SEC) / 60);
  const shifted = mins >= US_POST_END ? timeSec + DAY_SEC : timeSec;
  return new Date(shifted * 1000).toISOString().slice(0, 10);
}

/**
 * The chart time of the day a daily (or wider) bar stands for: midnight of
 * the trade date its stamp belongs to. Upstreams stamp a US daily bar either
 * at 00:00 New York of its trade date or at 21:00 the evening before, when
 * its overnight session opens; read as stamped, the second lands on the
 * previous day, beside that day's own bar.
 */
export function tradeDayChartSec(timeSec: number, tz: string): number {
  return Date.parse(`${venueTradeDateOfChartSec(timeSec, tz)}T00:00:00Z`) / 1000;
}

// Match market_protocol.symbology._bare_pair_segment before the first
// response supplies a venue. A USD suffix alone also matches RTYUSD and MGCUSD.
const fiat = new Set(`
  AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB
  BRL BSD BTN BWP BYN BZD CAD CDF CHF CLP CNH CNY COP CRC CUP CVE CZK DJF DKK
  DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD HNL HTG
  HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT
  LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MYR
  MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB
  RWF SAR SBD SCR SDG SEK SGD SHP SLE SOS SRD SSP STN SVC SYP SZL THB TJS TMT
  TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS VES VND VUV WST XAF XAG XAU XCD
  XCG XDR XOF XPD XPF XPT YER ZAR ZMW ZWG
`.trim().split(/\s+/));
const cryptoBases = new Set([
  'BTC', 'ETH', 'SOL', 'XRP', 'DOGE', 'ADA', 'LTC', 'BNB', 'AVAX', 'DOT',
  'LINK', 'SHIB', 'TRX', 'TON', 'BCH', 'XLM', 'UNI', 'ATOM', 'ETC', 'XMR',
  'NEAR', 'SUI', 'PEPE', 'USDT', 'USDC',
]);
const pairQuotes = new Set([...fiat, 'USDT', 'USDC', 'BTC', 'ETH']);

/** FX and crypto bars use UTC dates even when the display clock falls back to New York. */
export function onUTCTradeCalendar(symbol: string): boolean {
  const name = symbol.trim().toUpperCase();
  if (/^(?:X:|C:)|(?:=X|\.CRYPTO|\.FX)$/.test(name)) return true;
  const pair = /^([A-Z0-9]{2,})-([A-Z]+)$/.exec(name);
  if (pair) return pairQuotes.has(pair[2]);
  const quote = name.match(/USD[TC]?$/)?.[0] ?? (name.length === 6 ? name.slice(3) : '');
  if (!pairQuotes.has(quote)) return false;
  const base = name.slice(0, -quote.length);
  return fiat.has(base) || cryptoBases.has(base);
}

/**
 * Whether a symbol's daily bars are dated by the US trade date (a US-listed
 * equity's, {@link tradeDayChartSec}). An index, a foreign listing, and an FX
 * or crypto pair, whose clock only falls back to New York, keep their stamps.
 */
export function onUSTradeCalendar(symbol: string | null | undefined): boolean {
  return !!symbol && isUSEquity(symbol) && !/[=:]/.test(symbol) && !onUTCTradeCalendar(symbol);
}

/** {@link venueTradeDate} on `symbol`'s own clock and calendar. */
export function symbolTradeDate(at: number | Date, symbol: string | null | undefined): string {
  return venueTradeDate(at, timezoneForSymbol(symbol), onUSTradeCalendar(symbol));
}

/** {@link venueTradeDateOfChartSec} on `symbol`'s own clock and calendar. */
export function symbolTradeDateOfChartSec(timeSec: number, symbol: string | null | undefined): string {
  return venueTradeDateOfChartSec(timeSec, timezoneForSymbol(symbol), onUSTradeCalendar(symbol));
}

/**
 * Whether a print (Unix ms) belongs to the overnight session under way at
 * `now`: it falls in the overnight hours of the current trade date. A thin
 * name's last trade from a past night is not tonight's price.
 */
export function isOvernightPrint(ms: number | null | undefined, now: number | Date = Date.now()): boolean {
  return isSessionPrint(ms, 'overnight', now);
}

/** Whether a print (Unix ms) falls in `session`'s hours of the trade date under way at `now`. */
export function isSessionPrint(ms: number | null | undefined, session: ExtendedHoursType, now: number | Date = Date.now()): boolean {
  if (ms == null || !Number.isFinite(ms)) return false;
  return getExtendedHoursType(utcMsToChartSec(ms, US_MARKET_TZ)) === session
    && venueTradeDate(ms, US_MARKET_TZ) === venueTradeDate(now, US_MARKET_TZ);
}

/**
 * True when the head bar of a daily series is a SETTLED prior-session candle
 * (pre-market, weekends, holidays, the night before the next trade date)
 * rather than the current trade date's bar. Daily chart times are trade-date
 * midnights ({@link tradeDayChartSec}), compared against the trade date `now`
 * falls in on the venue's calendar. False for an empty/missing series.
 */
export function isSettledDailyHead(
  bars: readonly { time: number }[] | null | undefined,
  tz: string,
  now: Date = new Date(),
): boolean {
  const head = bars?.[bars.length - 1];
  if (!head) return false;
  return isSettledDailyHeadTime(head.time, tz, now);
}

/**
 * Head-bar-time core of {@link isSettledDailyHead} for callers that hold a
 * bare time. `usTradeDate` false keeps the venue's calendar date for a symbol
 * whose clock only falls back to New York ({@link onUSTradeCalendar}): its
 * day does not turn at 20:00.
 */
export function isSettledDailyHeadTime(headTimeSec: number, tz: string, now: Date = new Date(), usTradeDate = true): boolean {
  const today = venueTradeDate(now, tz, usTradeDate);
  return chartSecToDateStr(headTimeSec) !== today;
}

/**
 * The phase a symbol is in when the venue's phase is `phase`: only US-listed
 * equities trade overnight, so the night closes an index or a foreign listing.
 */
export function effectivePhase(phase: string | null, symbol: string | null | undefined): string | null {
  return phase === 'overnight' && !isUSEquity(symbol) ? 'closed' : phase;
}

/**
 * What the series' last value represents, driving the last-value price-line
 * styling: the extended session the head bar sits in (null for the regular
 * session or a daily bar), and whether that tape is settled. A settled
 * extended head bar reads "AH Close"/"PM Close"/"ON Close" rather than
 * claiming the official close. Null is a live regular-session price (default
 * bar-colored styling).
 */
export type PriceMark = { session: ExtendedHoursType | null; settled: boolean } | null;

/** Header venue-status badge. `live` = WS delivering; phase never overrides it. */
export type VenueBadge = 'live' | 'closed' | 'delayed';

export interface MarketSessionInputs {
  symbol: string | null | undefined;
  /** Legacy interval key (`1min` … `1day`). */
  interval: string;
  /** Server calendar phase (`overnight|pre|open|post|closed`); null = unknown (legacy backend). */
  phase: string | null;
  /** Chart fake-UTC seconds of the series head bar; null = empty series. */
  headBarTime: number | null;
  /** UTC trading day for a daily series plotted on a different clock. */
  headTradeDay?: number;
  /** WS currently delivering ticks for this symbol. */
  wsLive?: boolean;
  /** Injection point for tests. */
  now?: Date;
}

export interface MarketSession {
  priceMark: PriceMark;
  badge: VenueBadge;
  /** 1day head-bar live-quote folding allowed (venue actually trading). */
  foldDailyQuote: boolean;
  /** Show the dashed official-close reference line (US after-hours and overnight). */
  showRegularCloseLine: boolean;
}

/** Which session a head bar was printed in: an extended one, the regular one, or a whole day. */
type HeadSession = ExtendedHoursType | 'regular' | 'day';

/**
 * The head-bar sessions each phase has ended, whose last print is settled
 * tape however recent. Closed ends everything; overnight ends the day's
 * sessions (only an overnight head bar is live then); every later phase
 * of the trade date ends the night, so a thin name whose last print was at
 * 03:59 keeps reading as the overnight close until it trades again. A daily
 * head bar settles by its date instead, unless the venue is closed.
 */
const ENDED_BY_PHASE: Partial<Record<string, ReadonlySet<HeadSession>>> = {
  closed: new Set<HeadSession>(['pre', 'regular', 'post', 'overnight', 'day']),
  overnight: new Set<HeadSession>(['pre', 'regular', 'post']),
  pre: new Set<HeadSession>(['overnight']),
  open: new Set<HeadSession>(['overnight']),
  post: new Set<HeadSession>(['overnight']),
};

/** From 18:00 New York every commodity is done with today, and one that
 *  reopens in the evening is trading tomorrow's session. */
const COMMODITY_DAY_TURN_SEC = 6 * 60 * 60;

/** The day whose session a commodity's bar belongs to, from its New York chart
 *  time. FMP dates some Sunday evening sessions Sunday, which are Monday's. */
export function commoditySessionDate(timeSec: number): string {
  const turned = timeSec + COMMODITY_DAY_TURN_SEC;
  return chartSecToDateStr(new Date(turned * 1000).getUTCDay() === 0 ? turned + DAY_SEC : turned);
}

/**
 * Derive the session presentation state for one (symbol, interval) series.
 *
 * Price-mark precedence: a phase that has ended the head bar's session
 * settles it (a closed venue must never read as live, whatever window the
 * head bar sits in), and the head bar's window still picks WHICH settled
 * label applies: an ext-hours head bar settles as the extended close, not the
 * official one. Otherwise the head bar's own timestamp picks the
 * extended-hours label on US ext intervals; otherwise a daily series whose
 * head bar is not the current trade date's is a settled close. A null phase
 * falls back to the date-based rules alone (pre-CMDP behavior).
 */
export function deriveMarketSession({
  symbol,
  interval,
  phase: venuePhase,
  headBarTime, headTradeDay,
  wsLive = false,
  now = new Date(),
}: MarketSessionInputs): MarketSession {
  const phase = effectivePhase(venuePhase, symbol);
  const daily = interval === '1day';
  const extInterval = !daily && isUSEquity(symbol) && EXTENDED_HOURS_INTERVALS.has(interval);
  const extType = extInterval && headBarTime != null ? getExtendedHoursType(headBarTime) : null;
  let settledDailyHead = false;
  if (daily && headBarTime != null) {
    if (headTradeDay != null) settledDailyHead = isSettledDailyHeadTime(headTradeDay, 'UTC', now, false);
    else if (isCommodity(symbol)) settledDailyHead = commoditySessionDate(headBarTime) !== commoditySessionDate(utcMsToChartSec(now.getTime(), US_MARKET_TZ));
    else settledDailyHead = isSettledDailyHeadTime(headBarTime, timezoneForSymbol(symbol), now, onUSTradeCalendar(symbol));
  }
  const head: HeadSession = daily ? 'day' : extType ?? 'regular';

  let priceMark: PriceMark = null;
  if (headBarTime != null) {
    if (phase != null && ENDED_BY_PHASE[phase]?.has(head)) priceMark = { session: extType, settled: true };
    // A session comes round again each day: a head bar from an earlier trade
    // date's is that day's last print, not this one's (a name that has not
    // traded since last night is not trading tonight).
    else if (extType) priceMark = { session: extType, settled: usTradeDateOfChartSec(headBarTime) !== venueTradeDate(now, US_MARKET_TZ) };
    else if (settledDailyHead) priceMark = { session: null, settled: true };
  }

  return {
    priceMark,
    badge: wsLive ? 'live' : phase === 'closed' ? 'closed' : 'delayed',
    // Fold live quotes into the daily head bar only while the venue is
    // actually trading: post-close folding would stamp after-hours prices
    // into the settled daily candle (its close must stay the official close).
    // A null phase keeps the pre-CMDP date-only gate.
    foldDailyQuote:
      daily && headBarTime != null && !settledDailyHead && (phase == null || phase === 'open'),
    // Whenever the head bar is an after-hours or overnight bar — live or
    // settled — the last-value line marks the extended tape, so the official
    // close gets its own reference line.
    showRegularCloseLine: extType === 'post' || extType === 'overnight',
  };
}
