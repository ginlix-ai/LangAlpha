/**
 * How a US quote row splits into its last official close and the extended
 * session's move off it: one rule for the stock header and quote rows
 * (`sessionQuote`), the chart's dashed close line, the company overview and
 * the chat quote cards.
 *
 * A leaf module: the overview reads it in DOM-free tests.
 */
import { isOvernightPrint, type ExtendedHoursType } from '@/lib/bars/marketSession';
import type { ExtendedSessionFields } from '@/types/market';

/** The figures a row leads with: price, and its change and percent (null when it carries no change of its own). */
export interface SplitFigures {
  price: number;
  change: number | null;
  pct: number | null;
}

export interface SessionSplit {
  /**
   * The last official close (market convention): today's regular close after
   * hours with its change; before the open (overnight and pre-market) the
   * previous close of a rolled row with no change yet, or the regular close
   * of one that has not rolled with the day's change. Null when the row names
   * no such close.
   */
  headline: SplitFigures | null;
  /** The extended session's print against its own anchor, when the row shows one. */
  ext: { type: ExtendedHoursType; price: number; change: number | null; pct: number } | null;
}

const NO_SPLIT: SessionSplit = { headline: null, ext: null };

/** The session a quote row's own `market_status` names. Closed reads as after-hours: the last trade is the evening's. */
export function sessionOfMarketStatus(status: string | null | undefined): ExtendedHoursType | null {
  switch (status) {
    case 'overnight_trading': return 'overnight';
    case 'early_trading': return 'pre';
    case 'late_trading':
    case 'closed': return 'post';
    default: return null;
  }
}

function ownMove(row: ExtendedSessionFields, session: ExtendedHoursType): { pct: number | null; dollar: number | null } {
  if (session === 'pre') return { pct: row.earlyTradingChangePercent ?? null, dollar: row.earlyTradingChange ?? null };
  if (session === 'post') return { pct: row.lateTradingChangePercent ?? null, dollar: row.lateTradingChange ?? null };
  return { pct: row.overnightTradingChangePercent ?? null, dollar: row.overnightTradingChange ?? null };
}

/**
 * Split a row in `session` (the extended session in effect, or null for none)
 * into its headline close and its extended move, so the extended move is
 * never counted inside the headline change as well.
 *
 * - `livePrice`: a current print of the session (a live tick), which stands
 *   in for the row's extended price. Pre-market and after-hours it only
 *   prices a move the row has figures for: a tick alone may be the last
 *   regular print or the night's. Overnight it shows a move on its own, so
 *   pass none for a listing that does not trade overnight.
 * - `previousClose`: the caller's previous close, preferred over the row's
 *   for the headline.
 * - `dayChange`: the row's own change and percent, for a headline that
 *   carries the day but has no previous close or day change to measure it.
 * - `now`: when the row is read, for whether its last trade was tonight's; a
 *   saved quote passes its own time so it reads the same on any later day.
 */
export function splitSession(
  row: ExtendedSessionFields | null | undefined,
  session: ExtendedHoursType | null,
  {
    livePrice = null,
    previousClose = null,
    dayChange = null,
    now = Date.now(),
  }: {
    livePrice?: number | null;
    previousClose?: number | null;
    dayChange?: { change: number | null; pct: number | null } | null;
    now?: number | Date;
  } = {},
): SessionSplit {
  if (!row || !session) return NO_SPLIT;
  const rowPrev = row.previousClose ?? null;
  const prev = previousClose ?? rowPrev;
  // Prefer the provider-exact close; the change fields are served at reduced
  // precision (1dp), so deriving the close from them is off by cents.
  const regularChange = row.regularTradingChange ?? null;
  const regularClose = row.regularClose ?? (rowPrev != null && regularChange != null ? rowPrev + regularChange : null);

  // Before the open (overnight and pre-market) a rolled row is the coming
  // trade date's: its previous close is the last official close, and it has
  // no regular session of its own yet (producers fill its regular close from
  // its price, the night's print). An unrolled one still describes the day
  // that just traded, and reads like after-hours: it quotes the regular
  // session alone (it never rolls), or it still carries that day's change (a
  // row the vendor has not rolled yet).
  const preOpen = session === 'overnight' || session === 'pre';
  // With no older close the regular move is unknown, but the early trade
  // can still be measured from the official close.
  const noHistory = session === 'pre' && row.source === 'yfinance' && rowPrev == null
    && regularChange == null && regularClose != null;
  const unrolled = preOpen && (row.regularOnly === true || regularChange != null || noHistory);
  const lastClose = !preOpen ? null
    : unrolled ? regularClose ?? (row.regularOnly ? (row.price ?? null) : null)
      : rowPrev;
  const carriesDay = session === 'post' || (unrolled && !noHistory);
  const close = session === 'post' ? regularClose : unrolled ? lastClose : prev;
  let headline: SplitFigures | null = null;
  if (close != null) {
    const change = !carriesDay ? null : prev != null ? close - prev : (regularChange ?? dayChange?.change ?? null);
    const pct = !carriesDay ? null
      : prev ? (change != null ? (change / prev) * 100 : null)
        : (row.regularTradingChangePercent ?? dayChange?.pct ?? null);
    headline = { price: close, change, pct };
  }

  // The extended moves are declared against different closes: after-hours
  // vs today's regular close, pre-market and overnight vs the last official
  // close.
  const anchor = session === 'post' ? regularClose : lastClose;
  const { pct: ownPct, dollar } = ownMove(row, session);
  // A name with no overnight figures yet may still have printed tonight: a
  // live tick, or a last trade made in tonight's session, at that trade's
  // own price. Only the trade's own time says so; a row's `as_of` also moves
  // with quote updates, and its last minute may be the evening's.
  const nightPrint = session === 'overnight' && ownPct == null
    ? (livePrice ?? (isOvernightPrint(row.lastTradeAt, now) ? (row.lastTradePrice ?? null) : null))
    : null;
  // Without a move of its own or tonight's print, a session splits nothing:
  // the row's last minute, or a live tick, may be the previous session's.
  if (ownPct == null && nightPrint == null) return { headline, ext: null };

  // Extended price precedence: tonight's print or the live tick, then the
  // minute-aggregate close (the consolidated last sale, what the chart's bars
  // show; the provider's last trade and the change fields derived from it can
  // track an odd-lot print that doesn't update the official last), then the
  // exact dollar change, then the rounded percent. When a print is used, the
  // whole triple is re-derived from it so price, change and percent stay one
  // coherent statement. Nothing is rounded here: a sub-dollar move rounded to
  // the cent reads 0.00% on a +2% print. Overnight the minute close is passed
  // over: many names trade only odd lots at night, which move the row's
  // figures and print no minute, so its last minute is often the evening's
  // after-hours one.
  const lastMinute = session === 'overnight' ? null : (row.lastMinuteClose ?? null);
  const printed = nightPrint ?? livePrice ?? lastMinute;
  let price: number | null;
  let change: number | null;
  let pct: number | null = ownPct;
  if (printed != null && anchor != null) {
    price = printed;
    change = printed - anchor;
    if (anchor) pct = (change / anchor) * 100;
  } else {
    change = dollar ?? (anchor != null && ownPct != null ? anchor * (ownPct / 100) : null);
    price = livePrice ?? (anchor != null && change != null ? anchor + change : null);
  }
  if (price == null || pct == null) return { headline, ext: null };
  return { headline, ext: { type: session, price, change, pct } };
}
