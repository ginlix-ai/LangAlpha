import { api } from '@/api/client';
import { apiErrorStatus } from '@/api/errors';
import { TabFeedNotFound } from '@/lib/tabSources';
import { utcMsToChartSec } from '@/lib/utils';
import type { PackTabSource } from '@/packs/slots/filePanel';
import type { PackTabFeeds } from '@/packs/wire';

/**
 * A sample of serving a tab kind another pack adds, here the chart's replay: a
 * paper account that trades one symbol on the first session from the 10th of
 * each month, putting a fixed sum in, and selling it all instead in a quarter's
 * last month. It trades at the symbol's real daily closes, read from the
 * endpoint the chart reads a replay's daily bars from, so its fills sit on the
 * chart's candles and a holiday is simply a date with no bar; being on the
 * chart's own prices, the account sends no `splits`. Every figure the chart
 * shows is worked out here: the average cost and the open return leave fees
 * out, and each fee comes off realized P&L at its fill and off its trade's
 * return. Its ref is `SYMBOL:YYYY-MM-DD:YYYY-MM-DD`.
 */

/** What the chart tab replays, as the pack that adds the tab declares it. */
type ReplayFeed = PackTabFeeds['chart'];

const DAY = 86400;
const START_CASH = 10_000;
const MONTHLY = 1_000;
const FEE = 1;

/** A session's close, `time` at UTC midnight of its trade date. */
export interface DailyClose {
  time: number;
  close: number;
}

/** What `GET /api/v1/market-data/daily/stocks/{symbol}` answers, as far as the sample reads it. */
interface DailyBody {
  /** `time` in epoch milliseconds. */
  data?: { time?: number | null; close?: number | string | null }[];
  currency?: string | null;
  /** IANA zone of the listing's venue. */
  timezone?: string | null;
}

/**
 * The trade date a daily bar's stamp (epoch ms) stands for, as UTC midnight
 * in seconds, which is how a daily feed writes a date. The endpoint stamps a
 * bar at the start of its trade date on the venue's clock: 00:00 there, or
 * for a US listing 21:00 New York the evening before, when its overnight
 * session opens. On the venue's wall clock, with a stamp from 20:00 on counted
 * toward the next day, both are the date the chart's daily bar stands for.
 */
export function tradeDate(stampMs: number, tz: string): number {
  return Math.floor((utcMsToChartSec(stampMs, tz) + 4 * 3600) / DAY) * DAY;
}

/** The daily closes the endpoint answers, one per trade date, oldest first, from `start` through `end` (UTC midnights). */
export function dailyCloses(body: DailyBody | null | undefined, start: number, end: number): DailyClose[] {
  const tz = body?.timezone || 'America/New_York';
  const byDate = new Map<number, number>();
  for (const row of Array.isArray(body?.data) ? body.data : []) {
    const close = Number(row?.close);
    if (typeof row?.time !== 'number' || !(close > 0) || !Number.isFinite(close)) continue;
    const time = tradeDate(row.time, tz);
    if (time >= start && time <= end) byDate.set(time, close);
  }
  return [...byDate].sort(([a], [b]) => a - b).map(([time, close]) => ({ time, close }));
}

/** The account the rule above leaves on `closes` (one per session, oldest first). */
export function paperAccount(symbol: string, closes: readonly DailyClose[], currency?: string): ReplayFeed {
  const fills: ReplayFeed['fills'] = { time: [], symbol: [], qty: [] };
  const ledger = { time: [] as number[], equity: [] as number[], cash: [] as number[], realized: [] as number[] };
  type Maybe = (number | null)[];
  const held = { qty: [] as number[], avgCost: [] as Maybe, unrealized: [] as Maybe, ret: [] as Maybe, mark: [] as Maybe };
  const trades: { open: number; close: number | null; entry: number; exit: number | null; ret: number | null }[] = [];
  let cash = START_CASH;
  let qty = 0;
  let cost = 0;
  /** Fees on the position held, which its trade's return takes off. */
  let fees = 0;
  let realized = 0;
  const month = (t: number) => new Date(t * 1000).toISOString().slice(0, 7);
  const tradeDay = (i: number) => {
    const date = new Date(closes[i].time * 1000).getUTCDate();
    return date >= 10 && (i === 0 || month(closes[i - 1].time) !== month(closes[i].time) || new Date(closes[i - 1].time * 1000).getUTCDate() < 10);
  };
  const fill = (time: number, q: number, price: number) => {
    fills.time.push(time); fills.symbol.push(0); fills.qty.push(q);
    cash -= q * price + FEE;
    realized -= FEE;
    fees += FEE;
  };
  closes.forEach(({ time, close }, i) => {
    const quarterEnd = Number(month(time).slice(5)) % 3 === 0;
    if (tradeDay(i) && !quarterEnd) {
      const buy = Math.floor(Math.min(MONTHLY, cash - FEE) / close);
      if (buy > 0) {
        if (qty === 0) trades.push({ open: time, close: null, entry: close, exit: null, ret: null });
        fill(time, buy, close);
        cost += buy * close;
        qty += buy;
        trades.at(-1)!.entry = cost / qty;
      }
    } else if (tradeDay(i) && qty > 0) {
      const gain = qty * close - cost;
      realized += gain;
      fill(time, -qty, close);
      Object.assign(trades.at(-1)!, { close: time, exit: close, ret: (gain - fees) / cost });
      qty = 0; cost = 0; fees = 0;
    }
    ledger.time.push(time); ledger.equity.push(cash + qty * close); ledger.cash.push(cash); ledger.realized.push(realized);
    held.qty.push(qty); held.unrealized.push(qty * close - cost); held.mark.push(close);
    held.avgCost.push(qty ? cost / qty : null); held.ret.push(qty ? (qty * close) / cost - 1 : null);
  });
  return {
    title: `Paper account · monthly buyer · ${symbol}`,
    interval: '1day',
    ...(currency && { currency }),
    start: closes[0]?.time ?? 0,
    end: closes.at(-1)?.time ?? 0,
    symbols: [symbol],
    fills,
    ledger,
    holdings: { [symbol]: held },
    trades: {
      symbol: trades.map(() => 0), openTime: trades.map((t) => t.open), closeTime: trades.map((t) => t.close),
      side: trades.map(() => 1), entry: trades.map((t) => t.entry), exit: trades.map((t) => t.exit), ret: trades.map((t) => t.ret),
    },
    notes: ['Sample account: a monthly buyer at the daily closes'],
  };
}

/** Epoch seconds of a calendar date, NaN for one that is not on it: `Date.parse` reads February 30 as March 1. */
const date = (iso: string | undefined) => {
  const time = iso && /^\d{4}-\d{2}-\d{2}$/.test(iso) ? Date.parse(`${iso}T00:00:00Z`) : NaN;
  return Number.isFinite(time) && new Date(time).toISOString().slice(0, 10) === iso ? time / 1000 : NaN;
};

const aborted = (err: unknown) => err instanceof Error && (err.name === 'CanceledError' || err.name === 'AbortError');

export const paperSource: PackTabSource<'chart'> = {
  kind: 'chart',
  name: 'example.paper',
  async load(ref, { signal }) {
    const [raw, from, to] = ref.split(':');
    const symbol = raw?.trim().toUpperCase();
    const start = date(from);
    const end = date(to);
    // What the reader is shown: a ref the sample cannot read names no account.
    if (!symbol || !(start <= end)) throw new TabFeedNotFound(ref, `No paper account for "${ref}"`);
    let body: DailyBody;
    try {
      ({ data: body } = await api.get<DailyBody>(`/api/v1/market-data/daily/stocks/${encodeURIComponent(symbol)}`, {
        params: { from, to }, signal,
      }));
    } catch (err) {
      if (aborted(err) || apiErrorStatus(err) !== 404) throw err;
      throw new TabFeedNotFound(ref, `Could not load ${symbol}'s daily prices for the paper account`);
    }
    const closes = dailyCloses(body, start, end);
    if (!closes.length) throw new TabFeedNotFound(ref, `No daily prices for ${symbol} from ${from} to ${to}`);
    return paperAccount(symbol, closes, body.currency || undefined);
  },
};
