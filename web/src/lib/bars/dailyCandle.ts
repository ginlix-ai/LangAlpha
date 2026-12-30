import { utcMsToChartSec } from '@/lib/utils';
import { isCommodity, timezoneForSymbol } from './exchanges';
import { applyQuoteToDailyBar, type QuoteLike } from './formingBar';
import type { ChartBar } from './marketProtocol';
import { commoditySessionDate, deriveMarketSession, getExtendedHoursType, onUSTradeCalendar, symbolTradeDate, symbolTradeDateOfChartSec } from './marketSession';

export interface DailySource {
  head: ChartBar;
  phase: string | null;
  changedAt: Record<'close' | 'high' | 'low' | 'volume', number>;
}

// A poll can correct one field without superseding a live print on another.
// Repeating the same bar must not erase the last correction's time.
export function dailySource(previous: DailySource | undefined, head: ChartBar, phase: string | null, started: number): DailySource {
  const since = (field: keyof DailySource['changedAt']) =>
    previous?.head.time === head.time && previous.head[field] === head[field] ? previous.changedAt[field] : started;
  return { head, phase, changedAt: {
    close: since('close'), high: since('high'), low: since('low'), volume: since('volume'),
  } };
}

type Trade = { timestamp: number; receivedAt?: number; price: number; high?: number | null; low?: number | null };
type Snapshot = QuoteLike & { snapshotPrice?: number | null; requestedAt?: number; as_of?: number | null; liveTrade?: Trade };

export interface PreviousCandle {
  source: DailySource;
  bar: ChartBar;
}

export function dailyCandle(symbol: string, source: DailySource, quote?: Snapshot | null, tick?: Trade,
  previous?: PreviousCandle): ChartBar {
  const { head, phase, changedAt } = source;
  const { tradeDay } = head;
  if (!deriveMarketSession({
    symbol, interval: '1day', phase, headBarTime: head.time, headTradeDay: tradeDay,
  }).foldDailyQuote) return head;
  const commodity = isCommodity(symbol);
  const date = commodity ? commoditySessionDate(head.time) : symbolTradeDateOfChartSec(head.time, symbol);
  // Market time orders prints and selects a trading session. Only local
  // receipt/request times can be compared with the start of a local poll.
  const regular = (ms: number) => tradeDay != null
    ? ms >= tradeDay * 1000 && ms < (tradeDay + 86400) * 1000
    : commodity ? commoditySessionDate(utcMsToChartSec(ms, timezoneForSymbol(symbol))) === date
    : symbolTradeDate(ms, symbol) === date &&
    (!onUSTradeCalendar(symbol) || !getExtendedHoursType(utcMsToChartSec(ms, timezoneForSymbol(symbol))));
  // The cache's price is written through by WS. Its as_of and whole-day
  // aggregates still belong to the REST snapshot.
  const snapshot = quote?.as_of && quote.requestedAt != null && regular(quote.as_of) ? quote : undefined;
  const snapshotAt = snapshot?.requestedAt ?? 0;
  const eligible = (trade?: Trade) => trade && (trade.receivedAt ?? Infinity) >= changedAt.close &&
    trade.timestamp >= (snapshot?.as_of ?? 0) && regular(trade.timestamp) ? trade : undefined;
  const live = eligible(quote?.liveTrade);
  const direct = eligible(tick);
  const latest = direct && direct.timestamp >= (live?.timestamp ?? 0) ? direct : live;
  if (!latest && !snapshot && !previous) return head;
  const priceAt = latest ? latest.receivedAt ?? Infinity : snapshotAt;
  const snapshotPrice = snapshot?.liveTrade ? snapshot.snapshotPrice : snapshot?.price;
  let price = latest?.price ?? (snapshotAt >= changedAt.close ? snapshotPrice : undefined);
  if (!price || !Number.isFinite(price)) price = head.close;
  // An old print outside the corrected range would undo the correction itself.
  if ((price > head.high && priceAt < changedAt.high) || (price < head.low && priceAt < changedAt.low)) {
    price = head.close;
  }
  const extreme = (field: 'high' | 'low') => {
    // A minute can extend a fresh day snapshot, but cannot narrow it.
    const day = snapshotAt >= changedAt[field] ? snapshot?.[field] : null;
    const frame = priceAt >= changedAt[field] ? latest?.[field] : null;
    // The socket supplies one minute at a time. Carry the last displayed
    // range only until the poll revises that side of this session's candle.
    const prior = previous?.bar.time === head.time &&
      previous.source.changedAt[field] === changedAt[field] ? previous.bar[field] : null;
    const widen = field === 'high' ? Math.max : Math.min;
    let value = head[field];
    for (const part of [day, frame, prior]) {
      if (part != null && part > 0 && Number.isFinite(part)) value = widen(value, part);
    }
    return value;
  };
  return applyQuoteToDailyBar([head], {
    price, high: Math.max(price, extreme('high')), low: Math.min(price, extreme('low')),
    volume: snapshotAt >= changedAt.volume ? snapshot?.volume : undefined,
  })[0];
}
