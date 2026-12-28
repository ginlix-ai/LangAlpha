// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { ReplayFeed } from '../replayFeed';
import {
  barIndexAt, chartClock, closedCountAt, coverageNote, fillCountAt, fillMarkers, layFeed,
  onClock, openBracketAt, prepareFeed, quoteAt, readoutAt, REPLAY_LOOKBACK_BARS, tapeCovers,
  timelineMarks, tradeBarFrom, sessionCloseFor, shownMarkers, stretchAt,
} from '../replayModel';

const DAY = 86400;
const D0 = Date.UTC(2024, 0, 1) / 1000;
/** Bars at `times`, each a point either side of its close. */
const barsAt = (times: number[], close: (i: number) => number = () => 100) =>
  times.map((time, i) => ({ time, high: close(i) + 1, low: close(i) - 1, close: close(i) }));
/** Daily bars as the chart dates them: midnight of the session's date, written as UTC. */
const tape = (closes: number[]) => barsAt(closes.map((_, i) => D0 + i * DAY), (i) => closes[i]);
/** A producer's daily stamp: the session's close, 21:00 UTC. */
const at = (bar: number) => D0 + bar * DAY + 21 * 3600;

const CLOSES = [100, 101, 100, 110, 112, 115, 120, 119, 118, 110];

/**
 * Bar 2 buys 10 @ 100, bar 3 buys 10 more @ 110 (average 105), bar 6 sells
 * all 20 @ 120, bar 8 sells 5 short @ 118, bar 9 buys them back @ 110. The
 * figures are the producer's and deliberately not what the fills work out to:
 * whatever the chart shows must be what was sent.
 */
function feed(over: Partial<ReplayFeed> = {}): ReplayFeed {
  return {
    title: 'SMA run',
    interval: '1day',
    currency: 'USD',
    start: at(1),
    end: at(9),
    symbols: ['AAPL', 'MSFT'],
    fills: {
      time: [at(2), at(3), at(4), at(6), at(8), at(9)],
      symbol: [0, 0, 1, 0, 0, 0],
      qty: [10, 10, 3, -20, -5, 5],
    },
    ledger: {
      time: CLOSES.map((_, i) => at(i)),
      equity: [10000, 10000, 10000, 10100, 10140, 10200, 10300, 10300, 10290, 10330],
      cash: [10000, 10000, 9000, 7900, 7750, 7750, 10150, 10150, 10740, null],
      realized: [0, 0, -1, -2, -2, -2, 291, 291, null, 333],
    },
    holdings: {
      AAPL: {
        qty: [0, 0, 10, 20, 20, 20, 0, 0, -5, 0],
        avgCost: [null, null, 100, 105, 105, 105, null, null, 118, null],
        unrealized: [0, 0, 7, 77, 142, 777, 0, 0, null, 0],
        ret: [null, null, 0.01, 0.02, 0.0625, 0.07, null, null, -0.003, null],
        mark: CLOSES,
      },
    },
    trades: {
      symbol: [0, 1, 0], openTime: [at(2), at(4), at(8)], closeTime: [at(6), null, at(9)],
      side: [1, 1, -1], entry: [105, 50, 118], exit: [120, null, 110], ret: [0.1417, null, 0.0644],
    },
    notes: ['Ledger thinned to one row a day'],
    ...over,
  };
}

const lay = (f: ReplayFeed = feed(), bars = tape(CLOSES), symbol = 'AAPL') =>
  layFeed(prepareFeed(f, chartClock(f.interval, 'America/New_York'), f.interval), bars, symbol);

/** A feed of the chart symbol alone, its fills given as [bar, qty], with no holdings or trades. */
const traded = (fills: [number, number][], over: Partial<ReplayFeed> = {}) => feed({
  symbols: ['AAPL'],
  fills: {
    time: fills.map(([bar]) => at(bar)), symbol: fills.map(() => 0),
    qty: fills.map(([, qty]) => qty),
  },
  holdings: undefined,
  trades: undefined,
  ...over,
});

describe('where a time lands', () => {
  const bars = tape([1, 2, 3]);

  it('is the last bar opening at or before it', () => {
    expect(barIndexAt(bars, D0 - 1)).toBe(-1);
    expect(barIndexAt(bars, D0)).toBe(0);
    expect(barIndexAt(bars, D0 + DAY - 1)).toBe(0);
    expect(barIndexAt(bars, D0 + DAY)).toBe(1);
    expect(barIndexAt(bars, D0 + 99 * DAY)).toBe(2);
  });

  it('puts any stamp of a UTC date on that date\'s daily bar', () => {
    const clock = chartClock('1day', 'America/New_York');
    for (const hour of [0, 4, 14, 21, 23]) expect(barIndexAt(bars, clock(D0 + DAY + hour * 3600))).toBe(1);
  });

  it('moves an intraday stamp to the venue\'s wall clock, daylight saving included', () => {
    const clock = chartClock('5min', 'America/New_York');
    // 14:30 UTC is 09:30 in New York in winter (UTC-5) and 10:30 in summer (UTC-4).
    expect(clock(Date.UTC(2024, 0, 2, 14, 30) / 1000)).toBe(Date.UTC(2024, 0, 2, 9, 30) / 1000);
    expect(clock(Date.UTC(2024, 6, 2, 14, 30) / 1000)).toBe(Date.UTC(2024, 6, 2, 10, 30) / 1000);
  });

  it('puts the second pass of the hour the clocks go back over at its end, in order', () => {
    // New York goes back at 06:00 UTC on 3 November 2024: 05:30 and 06:30 both read 01:30.
    const clock = chartClock('5min', 'America/New_York');
    const utc = (h: number, m = 0) => Date.UTC(2024, 10, 3, h, m) / 1000;
    expect([utc(5, 30), utc(6, 5), utc(6, 30), utc(7), utc(7, 30)].map(clock)).toEqual([utc(1, 30), utc(2), utc(2), utc(2), utc(2, 30)]);
  });

  it('is the same instant on another zone\'s clock, on both sides of a clock change', () => {
    const wall = (m: number, d: number, h: number) => Date.UTC(2024, m - 1, d, h) / 1000;
    expect(onClock(wall(1, 3, 10), 'America/New_York', 'Asia/Hong_Kong')).toBe(wall(1, 3, 23));
    expect(onClock(wall(7, 3, 10), 'America/New_York', 'Asia/Hong_Kong')).toBe(wall(7, 3, 22));
    // Hours before and after New York moves its clocks on, at 02:00 on 10 March.
    expect(onClock(wall(3, 10, 1), 'America/New_York', 'Asia/Hong_Kong')).toBe(wall(3, 10, 14));
    expect(onClock(wall(3, 10, 4), 'America/New_York', 'Asia/Hong_Kong')).toBe(wall(3, 10, 16));
    expect(onClock(wall(3, 10, 16), 'Asia/Hong_Kong', 'America/New_York')).toBe(wall(3, 10, 4));
  });
});

describe('the readout at the playhead', () => {
  it('spans the feed\'s window and finds each fill and ledger row a bar', () => {
    const model = lay();
    expect([model.lo, model.hi]).toEqual([1, 9]);
    expect([...model.fillBar]).toEqual([2, 3, 4, 6, 8, 9]);
    expect([...model.ledgerBar]).toEqual(CLOSES.map((_, i) => i));
    expect(model.symbol).toBe(0);
  });

  it('is the account\'s own row, figure for figure, whatever the fills would work out to', () => {
    const model = lay();
    expect(readoutAt(model, 5)).toEqual({
      equity: 10200, change: 200, changePct: 10200 / 10000 - 1, cash: 7750, realized: -2,
      position: { qty: 20, avgCost: 105, chartCost: 105, unrealized: 777 },
      drawdown: 0, asOf: null, pricesOff: false,
    });
    // 10290 after a 10300 peak.
    expect(readoutAt(model, 8)!.drawdown).toBeCloseTo(10290 / 10300 - 1);
  });

  it('is unknown, never 0, wherever the account gives nothing', () => {
    const model = lay();
    expect(readoutAt(model, 8)).toMatchObject({ realized: null, position: { qty: -5, unrealized: null } });
    expect(readoutAt(model, 9)!.cash).toBeNull();
    const bare = feed({ holdings: { AAPL: { qty: feed().holdings!.AAPL.qty } } });
    bare.ledger = { time: bare.ledger.time, equity: bare.ledger.equity };
    expect(readoutAt(lay(bare), 4)).toMatchObject({
      cash: null, realized: null, position: { qty: 20, avgCost: null, chartCost: null, unrealized: null },
    });
    expect(readoutAt(lay(feed({ ledger: { time: [at(0)], equity: [0] } })), 4)!.changePct).toBeNull();
  });

  it('is nothing before the first row, and has no position for a symbol with no holdings', () => {
    const late = feed({ ledger: { time: [at(3)], equity: [10000] }, holdings: undefined });
    expect(readoutAt(lay(late), 2)).toBeNull();
    expect(readoutAt(lay(late), 3)).toMatchObject({ equity: 10000, position: null });
    expect(openBracketAt(lay(late), 4)).toBeNull();
    for (const symbol of ['MSFT', 'TSLA']) expect(readoutAt(lay(feed(), tape(CLOSES), symbol), 4)!.position).toBeNull();
  });
});

describe('the open position\'s line', () => {
  it('is at the row\'s cost, with the row\'s return, from the bar its trade opened on', () => {
    const model = lay();
    expect(openBracketAt(model, 1)).toBeNull();
    expect(openBracketAt(model, 4)).toEqual({ side: 1, qty: 20, price: 105, ret: 0.0625, bars: 2 });
    expect(openBracketAt(model, 6)).toBeNull();
    expect(openBracketAt(model, 8)).toEqual({ side: -1, qty: 5, price: 118, ret: -0.003, bars: 0 });
    expect(openBracketAt(model, 9)).toBeNull();
  });

  it('is left out where no open trade covers the row: none sent, another side, one opened later or already closed', () => {
    const one = (openBar: number, closeBar: number | null, side = 1): ReplayFeed['trades'] => ({
      symbol: [0], openTime: [at(openBar)], closeTime: [closeBar == null ? null : at(closeBar)], side: [side], entry: [105], exit: [null], ret: [null],
    });
    expect(openBracketAt(lay(feed({ trades: one(2, null) })), 4)).not.toBeNull();
    for (const trades of [undefined, one(5, null), one(1, 4), one(2, null, -1)]) {
      const model = lay(feed({ trades }));
      expect(openBracketAt(model, 4)).toBeNull();
      expect(readoutAt(model, 4)!.position).toMatchObject({ qty: 20, avgCost: 105 });
    }
  });

  it('is left out once a later fill shows that the row does not have, and is back at the next row', () => {
    const f = feed();
    const rows = [0, 1, 2, 4, 5];
    f.ledger = { time: rows.map(at), equity: rows.map(() => 10000) };
    f.holdings = { AAPL: { qty: [0, 0, 10, 20, 20], avgCost: [null, null, 100, 105, 105] } };
    const model = lay(f);
    expect([2, 3, 4].map((idx) => openBracketAt(model, idx)?.qty ?? null)).toEqual([10, null, 20]);
    expect(readoutAt(model, 3)!.position).toMatchObject({ qty: 10, avgCost: 100 });
  });

  it('turns to the other side with a flip at one time', () => {
    const f = traded([[2, 10], [4, -15]], {
      holdings: { AAPL: { qty: CLOSES.map((_, i) => (i < 2 ? 0 : i < 4 ? 10 : -5)), avgCost: CLOSES.map((_, i) => (i < 2 ? null : i < 4 ? 100 : 112)) } },
      trades: { symbol: [0, 0], openTime: [at(2), at(4)], closeTime: [at(4), null], side: [1, -1], entry: [100, 112], exit: [112, null], ret: [0.12, null] },
    });
    const model = lay(f);
    expect(openBracketAt(model, 3)).toMatchObject({ side: 1, bars: 1 });
    expect(openBracketAt(model, 4)).toMatchObject({ side: -1, qty: 5, price: 112, bars: 0 });
    expect(closedCountAt(model, 4)).toBe(1);
  });

  it('gives no count of bars to a trade opened before the first bar', () => {
    const model = lay(feed(), tape(CLOSES).slice(4));
    expect(openBracketAt(model, 0)).toMatchObject({ price: 105, bars: null });
    expect(model.closed[0]).toMatchObject({ entryBar: 0, exitBar: 2, bars: null, ret: 0.1417 });
  });
});

describe('closed trades', () => {
  it('are drawn as the account scored them, from the bar they close on', () => {
    const model = lay();
    expect([5, 6, 8, 9].map((idx) => closedCountAt(model, idx))).toEqual([0, 1, 1, 2]);
    expect(model.closed).toEqual([
      { entryBar: 2, exitBar: 6, entryPrice: 105, exitPrice: 120, ret: 0.1417, bars: 4 },
      { entryBar: 8, exitBar: 9, entryPrice: 118, exitPrice: 110, ret: 0.0644, bars: 1 },
    ]);
  });

  it('are not drawn where they were over before the first bar', () => {
    const model = lay(feed(), tape(CLOSES).slice(7));
    expect(model.closed).toEqual([expect.objectContaining({ entryPrice: 118, entryBar: 1, exitBar: 2 })]);
    expect(readoutAt(model, 0)!.realized).toBe(291);
  });

  it('are left out without an average in or out, and keep an unknown return', () => {
    const f = feed();
    f.trades!.entry[0] = null;
    f.trades!.ret[2] = null;
    expect(lay(f).closed).toEqual([expect.objectContaining({ entryBar: 8, ret: null })]);
    expect(readoutAt(lay(f), 9)!.pricesOff).toBe(false);
  });

  it('never close in a window that ends in the first pass of an hour they close in the second pass of', () => {
    // 05:30 and 06:30 UTC both read 01:30 in New York that night.
    const utc = (h: number, m = 0) => Date.UTC(2024, 10, 3, h, m) / 1000;
    const model = lay(feed({
      interval: '5min', start: utc(4), end: utc(5, 30), symbols: ['AAPL'],
      fills: { time: [utc(4)], symbol: [0], qty: [1] },
      ledger: { time: [utc(4), utc(5, 30)], equity: [1, 1] },
      holdings: { AAPL: { qty: [1, 1], avgCost: [100, 100] } },
      trades: { symbol: [0], openTime: [utc(4)], closeTime: [utc(6, 5)], side: [1], entry: [100], exit: [101], ret: [0.01] },
    }), barsAt([0, 1, 2, 3].map((h) => utc(h))));
    expect(model.closed).toEqual([]);
    expect(openBracketAt(model, model.hi)).toMatchObject({ price: 100 });
  });

  it('stay open through a window that ends before they close', () => {
    const model = lay(feed({ end: at(5) }), tape(CLOSES));
    expect(model.closed).toEqual([]);
    expect(openBracketAt(model, 5)).toMatchObject({ qty: 20 });
  });
});

describe('a price recorded before a split', () => {
  /** Holds 10 from bar 2 and `10 * ratio` from bar 5 on, where the split is; the chart's bars are adjusted for it. */
  const across = (ratio: number, declared: ReplayFeed['splits'] = { symbol: [0], time: [at(5)], ratio: [ratio] }) => {
    const own = (i: number) => CLOSES[i] * (i < 5 ? ratio : 1);
    return traded([[2, 10]], {
      holdings: {
        AAPL: {
          qty: CLOSES.map((_, i) => (i < 2 ? 0 : i < 5 ? 10 : 10 * ratio)),
          avgCost: CLOSES.map((_, i) => (i < 2 ? null : i < 5 ? own(2) : CLOSES[2])),
          mark: CLOSES.map((_, i) => own(i)),
        },
      },
      trades: { symbol: [0], openTime: [at(2)], closeTime: [at(8)], side: [1], entry: [own(2)], exit: [own(8)], ret: [0.18] },
      splits: declared,
    });
  };

  it.each([2, 1.5, 4, 25, 0.1, 0.01])('is divided by the %s:1 the account declares, and one from it on is not', (ratio) => {
    const model = lay(across(ratio));
    for (let idx = 2; idx < 8; idx++) expect(openBracketAt(model, idx)!.price, `bar ${idx}`).toBeCloseTo(100);
    expect(readoutAt(model, 4)!.position!.avgCost).toBeCloseTo(100 * ratio);
    expect(model.closed[0].entryPrice).toBeCloseTo(100);
    expect(model.closed[0].exitPrice).toBe(118);
    expect(readoutAt(model, 9)!.pricesOff).toBe(false);
  });

  it('is divided by every split after it, those after the window included, and by no other symbol\'s', () => {
    const f = across(2, { symbol: [0, 1, 0], time: [at(5), at(6), at(40)], ratio: [2, 7, 3] });
    const thirds = tape(CLOSES.map((c) => c / 3));
    expect(openBracketAt(lay(f, thirds), 4)!.price).toBeCloseTo(100 / 3);
    expect(openBracketAt(lay(f, thirds), 6)!.price).toBeCloseTo(100 / 3);
  });

  it('is as it was on bars that are as traded too', () => {
    const f = across(2);
    const bars = barsAt(CLOSES.map((_, i) => D0 + i * DAY), (i) => CLOSES[i] * (i < 5 ? 2 : 1));
    const model = layFeed(prepareFeed(f, chartClock('1day', 'America/New_York'), '1day'), bars, 'AAPL', null, 'raw');
    expect([4, 5].map((idx) => openBracketAt(model, idx)!.price)).toEqual([200, 100]);
    expect(model.closed[0]).toMatchObject({ entryPrice: 200, exitPrice: 118 });
    expect(readoutAt(model, 9)!.pricesOff).toBe(false);
  });

  it('draws lines on bars less their dividends only for an account run on those prices', () => {
    const whole = (marks: number[]) => {
      const f = traded([[2, 10]], {
        holdings: { AAPL: { qty: CLOSES.map((_, i) => (i < 2 ? 0 : 10)), avgCost: CLOSES.map((_, i) => (i < 2 ? null : 100)), mark: marks } },
        trades: { symbol: [0], openTime: [at(2)], closeTime: [null], side: [1], entry: [100], exit: [null], ret: [null] },
      });
      return layFeed(prepareFeed(f, chartClock('1day', 'America/New_York'), '1day'), tape(CLOSES), 'AAPL', null, 'dividend_adjusted');
    };
    expect(openBracketAt(whole(CLOSES), 5)).toMatchObject({ price: 100 });
    // As traded, 4% above bars that have a dividend taken out until bar 6: level with them again after it.
    const drifting = whole(CLOSES.map((c, i) => (i < 6 ? c * 1.04 : c)));
    for (const idx of [3, 8]) expect(openBracketAt(drifting, idx)).toBeNull();
    expect(readoutAt(drifting, 8)).toMatchObject({ pricesOff: true, position: { qty: 10, avgCost: 100 } });
  });

  it('is on the new shares anywhere on the date of a daily feed\'s split', () => {
    const f = across(2, { symbol: [0], time: [D0 + 5 * DAY + 23 * 3600], ratio: [2] });
    expect(openBracketAt(lay(f), 5)!.price).toBeCloseTo(100);
  });

  it('is not placed where the marks say the chart is on another scale, until they agree again', () => {
    const model = lay(across(2, { symbol: [], time: [], ratio: [] }));
    // Bars 0 to 4 are on the old shares, and nothing says so.
    expect([...model.pricesFit]).toEqual([0, 0, 0, 0, 0, 1, 1, 1, 1, 1]);
    expect(openBracketAt(model, 4)).toBeNull();
    expect(readoutAt(model, 4)).toMatchObject({ pricesOff: true, position: { qty: 10, avgCost: 200, chartCost: null } });
    expect(openBracketAt(model, 6)).toMatchObject({ price: 100 });
    // Its entry is among those prices, so the trade is left out once it closes, and not a bar before.
    expect(model.closed).toEqual([]);
    expect([5, 7, 8, 9].map((idx) => readoutAt(model, idx)!.pricesOff)).toEqual([false, false, true, true]);
  });
});

describe('the check of a mark against its bar', () => {
  const marked = (mark: (number | null)[], bars = tape(CLOSES)) => [...lay(feed({ holdings: { AAPL: { qty: CLOSES.map(() => 0), mark } } }), bars).pricesFit];

  it('takes a mark up to a tenth outside the bar\'s low and high', () => {
    // Bar 0 runs from 99 to 101.
    for (const [mark, fits] of [[89.2, 1], [89, 0], [111, 1], [111.2, 0]]) expect(marked([mark, ...Array(9).fill(null)])[0], String(mark)).toBe(fits);
  });

  it('keeps the last verdict over rows it cannot check, and takes prices as given before the first', () => {
    expect(marked([null, null, 200, null, null, 115, null, 238, null, null])).toEqual([1, 1, 0, 0, 0, 1, 1, 0, 0, 0]);
    // Bar 2 is missing, so its row shows at bar 3, against which its mark says nothing.
    expect(marked([null, null, 200, ...Array(7).fill(null)], tape(CLOSES).filter((_, i) => i !== 2))).toEqual(Array(10).fill(1));
  });

  it('reads two marks inside one wide bar as one scale', () => {
    // A day that fell from 100 to 78: marks of both, and no split.
    const minute = (hhmm: string) => Date.UTC(2024, 0, 2, Number(hhmm.slice(0, 2)) + 5, Number(hhmm.slice(3))) / 1000;
    const times = [minute('09:45'), minute('15:30')];
    const f = traded([], {
      interval: '1min', start: times[0], end: times[1], ledger: { time: times, equity: [1, 1] },
      holdings: { AAPL: { qty: [10, 10], avgCost: [100, 100], mark: [100, 78] } },
    });
    const bars = [{ time: Date.UTC(2024, 0, 2) / 1000, high: 101, low: 77, close: 78 }];
    const model = layFeed(prepareFeed(f, chartClock('1min', 'America/New_York'), '1day'), bars, 'AAPL');
    expect([...model.pricesFit]).toEqual([1, 1]);
  });
});

describe('a daily feed on an intraday chart', () => {
  const NY = 'America/New_York';
  /** 5-minute bars of regular hours on two January sessions, on the chart's clock. */
  const fiveMin = barsAt([2, 3].flatMap((day) => Array.from({ length: 78 }, (_, i) => Date.UTC(2024, 0, day, 9, 30) / 1000 + i * 300)), (i) => 100 + (i % 78));
  const lastOf = (day: number) => fiveMin.findLastIndex((b) => b.time < Date.UTC(2024, 0, day + 1) / 1000);
  const firstOf = (day: number) => fiveMin.findIndex((b) => b.time >= Date.UTC(2024, 0, day) / 1000);

  it('lands each stamp of a date on that date\'s last bar, whatever the chart interval', () => {
    const daily = feed({
      interval: '1day',
      start: Date.UTC(2024, 0, 2) / 1000,
      end: Date.UTC(2024, 0, 3) / 1000,
      symbols: ['AAPL'],
      // Midnight UTC of Jan 3 is still Jan 2 in New York, and the venue's clock would put it a session early.
      fills: { time: [Date.UTC(2024, 0, 2, 21) / 1000, Date.UTC(2024, 0, 3) / 1000], symbol: [0, 0], qty: [10, -10] },
      ledger: { time: [Date.UTC(2024, 0, 2) / 1000, Date.UTC(2024, 0, 3, 14, 30) / 1000], equity: [10000, 10100] },
      holdings: undefined,
    });
    const model = layFeed(prepareFeed(daily, chartClock('5min', NY), '5min'), fiveMin, 'AAPL');
    expect([...model.fillBar]).toEqual([lastOf(2), lastOf(3)]);
    expect([...model.ledgerBar]).toEqual([lastOf(2), lastOf(3)]);
    expect([model.lo, model.hi]).toEqual([lastOf(2), lastOf(3)]);
    expect(firstOf(3)).toBe(lastOf(2) + 1);
  });

  it('checks a date\'s mark against all of the date\'s bars, not the last one, which may be after hours', () => {
    const close = Date.UTC(2024, 0, 2, 21) / 1000;
    const f = feed({
      start: close, end: close, symbols: ['AAPL'], fills: { time: [close], symbol: [0], qty: [10] },
      ledger: { time: [close], equity: [10000] }, holdings: { AAPL: { qty: [10], avgCost: [150], mark: [150] } },
      trades: { symbol: [0], openTime: [close], closeTime: [null], side: [1], entry: [150], exit: [null], ret: [null] },
    });
    // The date's close is 150; its last bar, after hours, is at 120.
    const bars = fiveMin.slice(0, 78).map((b, i) => (i === 77 ? { ...b, low: 119, high: 121, close: 120 } : { ...b, low: 145, high: 151, close: 150 }));
    const model = layFeed(prepareFeed(f, chartClock('1day', NY), '5min'), bars, 'AAPL');
    expect(openBracketAt(model, 77)).toMatchObject({ price: 150 });
  });

  it('keeps an intraday feed on the venue\'s clock on a daily chart, a day\'s bar ending at its session\'s close', () => {
    const intraday = traded([], {
      interval: '5min',
      fills: {
        // 20:00 UTC on Jan 2 is 15:00 in New York, in the session; 01:30 UTC on Jan 3 is 20:30 on Jan 2, after its close.
        time: [Date.UTC(2024, 0, 2, 20) / 1000, Date.UTC(2024, 0, 3, 1, 30) / 1000], symbol: [0, 0], qty: [5, 5],
      },
    });
    const days = tape([1, 2, 3, 4]);
    const model = layFeed(prepareFeed(intraday, chartClock(intraday.interval, NY), '1day'), days, 'AAPL');
    expect([...model.fillBar]).toEqual([1, 2]);
  });
});

describe('fill markers, trade jumps and the timeline', () => {
  const look = { up: 'green', down: 'red', label: (f: { side: number; qty: number }) => `${f.side > 0 ? '+' : '-'}${f.qty}` };

  it('marks each of the chart symbol\'s fills at its bar, the ones in by a bar a prefix', () => {
    const model = lay();
    const markers = fillMarkers(model, look);
    expect(markers).toHaveLength(5);
    expect(markers[0]).toEqual({ time: D0 + 2 * DAY, position: 'belowBar', shape: 'arrowUp', color: 'green', text: '+10' });
    expect(markers[2]).toMatchObject({ position: 'aboveBar', shape: 'arrowDown', color: 'red', text: '-20' });
    expect([1, 3, 6, 9].map((idx) => fillCountAt(model, idx))).toEqual([0, 2, 3, 5]);
  });

  it('draws no fill before the first bar, and none past the last', () => {
    const model = lay(feed(), tape(CLOSES).slice(3, 8));
    // The fill at bar 2 is before the tape's first bar (bar 3 of the feed); those at bars 8 and 9 are after its last.
    expect(model.fills.map((f) => f.bar)).toEqual([0, 3, 5, 5]);
    expect(fillMarkers(model, look).map((m) => m.time)).toEqual([D0 + 3 * DAY, D0 + 6 * DAY]);
    expect([0, 4].map((idx) => fillCountAt(model, idx))).toEqual([1, 2]);
    expect(tradeBarFrom(model, 3, 1)).toBeNull();
  });

  it('labels a marker only where it has room, by what came before, and always the newest of each side', () => {
    const days = 40;
    // A buy a day, and a sale on bar 25.
    const f = traded(Array.from({ length: days }, (_, i): [number, number] => [i, i === 25 ? -1 : 1]), {
      start: at(0), end: at(days), ledger: { time: [at(0)], equity: [1] },
    });
    const model = lay(f, tape(Array.from({ length: days }, () => 100)));
    const markers = fillMarkers(model, look);
    const labels = (count: number) => shownMarkers(model, markers, count).flatMap((m, i) => (m.text ? [i] : []));
    expect(labels(1)).toEqual([0]);
    expect(labels(5)).toEqual([4]);
    expect(labels(16)).toEqual([0, 15]);
    expect(labels(28)).toEqual([0, 10, 25, 27]);
    expect(labels(40)).toEqual([0, 10, 20, 25, 39]);
    expect(shownMarkers(model, markers, 40)).toHaveLength(40);
    // A phone's plot has room for the newest of each side alone.
    expect(shownMarkers(model, markers, 40, true).flatMap((m, i) => (m.text ? [i] : []))).toEqual([25, 39]);
  });

  it('jumps between the chart symbol\'s fills', () => {
    const model = lay();
    expect(tradeBarFrom(model, 3, 1)).toBe(6);
    expect(tradeBarFrom(model, 6, -1)).toBe(3);
    expect(tradeBarFrom(model, 2, -1)).toBeNull();
    expect(tradeBarFrom(model, 9, 1)).toBeNull();
  });

  it('lays drawdown per ledger row and a tick per fill, the chart symbol\'s apart', () => {
    const marks = timelineMarks(lay());
    expect([...marks.fillSide]).toEqual([1, 1, 1, -1, -1, 1]);
    expect([...marks.fillMine]).toEqual([1, 1, 0, 1, 1, 1]);
    expect(marks.dd[8]).toBeCloseTo(10290 / 10300 - 1);
  });

  it('wants lookback bars before the feed\'s start and bars through its end', () => {
    const many = Array.from({ length: REPLAY_LOOKBACK_BARS + 20 }, (_, i) => 100 + i);
    const f = feed({ start: at(REPLAY_LOOKBACK_BARS + 2), end: at(REPLAY_LOOKBACK_BARS + 19) });
    const prepared = prepareFeed(f, chartClock('1day', 'UTC'), '1day');
    expect(tapeCovers(tape(many), prepared, DAY)).toBe(true);
    expect(tapeCovers(tape(many).slice(5), prepared, DAY)).toBe(false);
    expect(tapeCovers(tape(many).slice(0, -5), prepared, DAY)).toBe(false);
  });
});

describe('the quote at the playhead', () => {
  const bars = (n: number, step = DAY) => Array.from({ length: n }, (_, i) => ({
    time: D0 + i * step, open: 100 + i, high: 101 + i + (i === 10 ? 1000 : 0), low: 99 + i, close: 100 + i, volume: 10 * i,
  }));

  it('reads the bar, the close before it and the year behind it', () => {
    const daily = bars(500);
    const q = quoteAt(daily, 400, '1day')!;
    expect(q.bar).toBe(daily[400]);
    expect(q.prevClose).toBe(daily[399].close);
    // The year runs from bar 36 to 400; the spike at bar 10 is out of it.
    expect(q.high52).toBe(daily[400].high);
    expect(q.low52).toBe(daily[36].low);
    expect(quoteAt(daily, 370, '1day')!.high52).toBe(daily[10].high);
  });

  it('leaves the range out when the bars do not reach back a year, or are intraday', () => {
    const daily = bars(500);
    expect(quoteAt(daily, 100, '1day')).toMatchObject({ prevClose: daily[99].close, high52: null, low52: null });
    expect(quoteAt(bars(2000, 300), 1500, '5min')).toMatchObject({ prevClose: null, high52: null, low52: null });
    expect(quoteAt(daily, 0, '1day')!.prevClose).toBeNull();
    expect(quoteAt(daily, 600, '1day')).toBeNull();
  });
});

describe('what a bar contains', () => {
  const HOUR = 3600;
  const wall = (date: string, hhmm: string) => Date.parse(`${date}T${hhmm}:00Z`) / 1000;
  const EST = 5 * HOUR;
  const OPENS = ['09:30', '10:30', '11:30', '12:30', '13:30', '14:30', '15:30'];
  /** Hour bars of New York sessions, the 15:30 bar last. */
  const hours = (days: string[], opens = OPENS) => barsAt(days.flatMap((d) => opens.map((o) => wall(d, o))));
  /** A run through the last bar's session, so a record after a close shows at the next. */
  const run = (fills: number[], rows: number[], end = Math.max(...fills, ...rows) + DAY): ReplayFeed => ({
    title: 'Run', interval: '1hour', start: Math.min(...fills, ...rows), end, symbols: ['AAPL'],
    fills: { time: fills, symbol: fills.map(() => 0), qty: fills.map(() => 1) },
    ledger: { time: rows, equity: rows.map(() => 10000) },
  });
  const layOn = (f: ReplayFeed, bars: ReturnType<typeof barsAt>, symbol = 'AAPL') =>
    layFeed(prepareFeed(f, chartClock(f.interval, 'America/New_York'), '1hour'), bars, symbol);

  it('ends the 15:30 hour bar at the 16:00 close: a 16:00 row shows next session on time, a 16:05 fill late', () => {
    const bars = hours(['2024-01-02', '2024-01-03']);
    const model = layOn(run([wall('2024-01-02', '15:45') + EST, wall('2024-01-02', '16:05') + EST], [wall('2024-01-02', '16:00') + EST]), bars);
    expect([...model.fillBar]).toEqual([6, 7]);
    expect(model.ledgerBar[0]).toBe(7);
    // Not current at the bar it shows on, so the readout says when it was.
    expect(readoutAt(model, 7)!.asOf).toBe(wall('2024-01-02', '16:00'));
    const fill = wall('2024-01-02', '16:05');
    expect(coverageNote(model)).toEqual({ late: { count: 1, from: fill, to: fill }, past: null, beyond: null });
  });

  it('does not end a bar at a close the chart does not know: a pair that trades around the clock', () => {
    const bars = barsAt([wall('2024-01-02', '15:30'), wall('2024-01-02', '16:30')], () => 40_000);
    const f = { ...run([wall('2024-01-02', '16:05') + EST], [wall('2024-01-02', '16:05') + EST]), symbols: ['BTCUSD'] };
    const model = layOn(f, bars, 'BTCUSD');
    expect([model.fillBar[0], model.ledgerBar[0], model.ledgerOnTime[0]]).toEqual([0, 0, 1]);
    expect(coverageNote(model)).toBeNull();
  });

  it('leaves an early close to the bar\'s own end: a record minutes after it shows on the session\'s last bar', () => {
    // Nov 27 2026 closes at 13:00; the chart knows only the 16:00 close.
    const bars = [...hours(['2026-11-27'], OPENS.slice(0, 4)), ...hours(['2026-11-30'])];
    const model = layOn(run(
      [wall('2026-11-27', '13:10') + EST, wall('2026-11-27', '13:40') + EST], [wall('2026-11-27', '09:30') + EST], wall('2026-11-30', '15:59') + EST,
    ), bars);
    expect([...model.fillBar]).toEqual([3, 4]);
    expect(coverageNote(model)!.late).toMatchObject({ count: 1 });
  });
});

describe('a figure that changes with no bar for it, in the coverage note', () => {
  /** Holds 10 from a buy at bar 2; the rows repeat each other but for `figure` at row `row` on, if any. */
  const changed = (figure: 'avgCost' | 'unrealized' | 'ret' | 'mark' | 'realized' | null, row: number) => {
    const f = traded([[2, 10]], {
      ledger: { time: CLOSES.map((_, i) => at(i)), equity: CLOSES.map(() => 10000), realized: CLOSES.map(() => 0) },
      holdings: {
        AAPL: {
          qty: CLOSES.map((_, i) => (i >= 2 ? 10 : 0)), avgCost: CLOSES.map((_, i) => (i < 2 ? null : 100)),
          unrealized: CLOSES.map(() => 0), ret: CLOSES.map(() => 0), mark: CLOSES.map(() => 100),
        },
      },
    });
    const col = figure === 'realized' ? f.ledger.realized : figure && f.holdings!.AAPL[figure];
    if (col) for (let i = row; i < col.length; i++) col[i] = 101;
    return f;
  };
  const holey = tape(CLOSES).filter((_, i) => i !== 5);

  it('notes a row that changes any figure shown, and none that repeats the one before or moves only the mark', () => {
    for (const figure of [null, 'mark'] as const) expect(coverageNote(lay(changed(figure, 5), holey)), String(figure)).toBeNull();
    for (const figure of ['avgCost', 'unrealized', 'ret', 'realized'] as const) {
      const model = lay(changed(figure, 5), holey);
      const time = model.prepared.ledgerTime[5];
      expect(coverageNote(model)!.late, figure).toEqual({ count: 1, from: time, to: time });
    }
  });

  it('counts no fill from before the first bar, which is not drawn at a later one', () => {
    // The bars start two days into the window, on bar 3: bar 2's fill has none, and its row shows at bar 3 with bar 1's.
    const model = lay(feed(), tape(CLOSES).slice(3));
    expect(model.fills[0].bar).toBe(0);
    expect(coverageNote(model)!.late).toEqual({ count: 1, from: model.prepared.ledgerTime[2], to: model.prepared.ledgerTime[2] });
  });

  it('notes one past the last bar, which never shows', () => {
    const short = tape(CLOSES).slice(0, 9);
    expect(coverageNote(lay(changed(null, 9), short))).toBeNull();
    expect(coverageNote(lay(changed('avgCost', 9), short))).toEqual({ late: null, past: { count: 1, after: short[8].time }, beyond: null });
  });
});

describe('when the account\'s figures are current', () => {
  const MIN = 60;
  const wall = (hhmm: string) => Date.UTC(2024, 0, 2, Number(hhmm.slice(0, 2)), Number(hhmm.slice(3))) / 1000;
  const utc = (chart: number) => chart + 5 * 3600;
  const hours = barsAt(Array.from({ length: 7 }, (_, i) => wall('09:30') + i * 3600));
  const minutes = barsAt(Array.from({ length: 390 }, (_, i) => wall('09:30') + i * MIN));
  const at1 = (rows: string[], fills: string[] = []): ReplayFeed => ({
    title: 'Run', interval: '1min', start: utc(wall('09:30')), end: utc(wall('15:59')), symbols: ['AAPL'],
    fills: { time: fills.map((t) => utc(wall(t))), symbol: fills.map(() => 0), qty: fills.map(() => 1) },
    ledger: { time: rows.map((t) => utc(wall(t))), equity: rows.map(() => 10000) },
  });
  const layOn = (f: ReplayFeed, interval: string, bars: ReturnType<typeof barsAt>) =>
    layFeed(prepareFeed(f, chartClock(f.interval, 'America/New_York'), interval), bars, 'AAPL');

  it('says "as of" for a delayed row, at the bar it is first shown on', () => {
    // 08:00 is before the first bar: the row shows at 09:30, as of 08:00.
    const model = layOn(at1(['08:00']), '1min', minutes);
    expect(model.ledgerBar[0]).toBe(0);
    expect(readoutAt(model, 0)!.asOf).toBe(wall('08:00'));
  });

  it('says "as of" for a row a later fill in the same bar has moved on from', () => {
    const model = layOn(at1(['10:35'], ['10:50']), '1hour', hours);
    expect([model.ledgerBar[0], model.fillBar[0]]).toEqual([1, 1]);
    expect(readoutAt(model, 1)!.asOf).toBe(wall('10:35'));
  });

  it('reads a current row plainly on its own bar, and "as of" on later bars', () => {
    const model = layOn(at1(['10:35'], ['10:20']), '1hour', hours);
    expect(readoutAt(model, 1)!.asOf).toBeNull();
    expect(readoutAt(model, 2)!.asOf).toBe(wall('10:35'));
  });
});

describe('a feed\'s symbols in the chart\'s spelling', () => {
  it.each([
    ['700.HK', '0700.HK'],
    ['600519.ss', '600519.SH'],
    ['BRK.B', 'BRK-B'],
  ])('reads the position, markers and trades of %s on the %s chart', (feedSymbol, chartSymbol) => {
    const f = feed({ symbols: [feedSymbol, 'MSFT'], holdings: { [feedSymbol]: feed().holdings!.AAPL } });
    const model = lay(f, tape(CLOSES), chartSymbol);
    expect(model.symbol).toBe(0);
    expect(readoutAt(model, 4)!.position).toMatchObject({ qty: 20, avgCost: 105 });
    expect(fillCountAt(model, 9)).toBe(5);
    expect(openBracketAt(model, 4)).toMatchObject({ side: 1, qty: 20 });
    expect(closedCountAt(model, 9)).toBe(2);
  });
});

describe('trades and records against the window', () => {
  /**
   * The window is bars 1 to 9. A fill at bar 0 is before it (the position it
   * opens on), a fill and a ledger row at bar 12 after its end.
   */
  const f = traded([[0, 5], [2, 5], [6, -5], [12, -5]], {
    ledger: { time: [...CLOSES.map((_, i) => at(i)), at(12)], equity: [...CLOSES.map(() => 10000), 20000] },
    holdings: { AAPL: { qty: [...CLOSES.map((_, i) => (i < 2 ? 5 : i < 6 ? 10 : 5)), 0] } },
  });
  const LONG = [...CLOSES, 111, 112, 113, 114, 115];

  it.each([['a short fetched tape', CLOSES], ['a long live tape', LONG]])('jumps only within it on %s', (_, closes) => {
    const model = lay(f, tape(closes));
    expect([model.lo, model.hi]).toEqual([1, 9]);
    expect(tradeBarFrom(model, 1, 1)).toBe(2);
    expect(tradeBarFrom(model, 2, 1)).toBe(6);
    // The fill at bar 12 is after the feed's end, and the one at bar 0 before the window.
    expect(tradeBarFrom(model, 6, 1)).toBeNull();
    expect(tradeBarFrom(model, 9, 1)).toBeNull();
    expect(tradeBarFrom(model, 6, -1)).toBe(2);
    expect(tradeBarFrom(model, 2, -1)).toBeNull();
    // What comes after the end is in nothing: the position, the equity, the markers, the timeline.
    const lastBar = closes.length - 1;
    expect(readoutAt(model, lastBar)).toMatchObject({ position: { qty: 5 }, equity: 10000 });
    expect(fillCountAt(model, lastBar)).toBe(3);
    expect(timelineMarks(model).fillBar).toHaveLength(3);
    expect(coverageNote(model)).toEqual({ late: null, past: null, beyond: { count: 2, end: model.prepared.end } });
  });
});

describe('the session close a bar is capped at', () => {
  it('is the venue\'s close for a listing on its own clock, and none for a pair that trades around the clock or a chart on another clock', () => {
    expect(sessionCloseFor('AAPL', 'America/New_York')).toBe(16 * 3600);
    expect(sessionCloseFor('BTCUSD', 'America/New_York')).toBeNull();
    expect(sessionCloseFor('EURUSD', 'America/New_York')).toBeNull();
    expect(sessionCloseFor('AAPL', 'UTC')).toBeNull();
  });
});

it('ends the feed at its instant, not at the hour the clocks repeat', () => {
  // Ends at 01:05 of the second pass; the sale at 01:40 reads as the same time on New York's clock.
  const [buy, end, sell] = [[3, 0], [6, 5], [6, 40]].map(([h, m]) => Date.UTC(2024, 10, 3, h, m) / 1000);
  const f = feed({
    interval: '5min', start: buy, end, symbols: ['BTC-USD'], fills: { time: [buy, sell], symbol: [0, 0], qty: [1, -1] },
    ledger: { time: [buy, sell], equity: [1, 2] }, holdings: { 'BTC-USD': { qty: [1, 0], avgCost: [100, null] } },
    trades: { symbol: [0], openTime: [buy], closeTime: [sell], side: [1], entry: [100], exit: [110], ret: [0.1] },
  });
  const bars = barsAt(Array.from({ length: 96 }, (_, i) => Date.UTC(2024, 10, 2, 20) / 1000 + i * 300));
  const model = layFeed(prepareFeed(f, chartClock('5min', 'America/New_York'), '5min'), bars, 'BTC-USD', null);
  expect(model.prepared.beyond).toBe(2);
  expect(model.closed).toEqual([]);
  expect(openBracketAt(model, model.hi)).toMatchObject({ qty: 1, price: 100 });
});

describe('an open line against what came after its row', () => {
  /** Two buys, and a ledger with a row for the first alone; the trade stays open. */
  const thinned = (buys: number[], row: number, over: Partial<ReplayFeed> = {}) => feed({
    symbols: ['AAPL'], fills: { time: buys, symbol: buys.map(() => 0), qty: buys.map(() => 10) },
    ledger: { time: [row], equity: [10000] }, holdings: { AAPL: { qty: [10], avgCost: [100] } },
    trades: { symbol: [0], openTime: [buys[0]], closeTime: [null], side: [1], entry: [100], exit: [null], ret: [null] },
    ...over,
  });

  it('goes with the second fill of an hour the clocks repeat, which the chart shows at one time with the first', () => {
    // 01:05 and 01:30 of the second pass, both at the hour's end on New York's clock.
    const [first, second] = [Date.UTC(2024, 10, 3, 6, 5) / 1000, Date.UTC(2024, 10, 3, 6, 30) / 1000];
    const f = thinned([first, second], first, { interval: '5min', symbols: ['BTC-USD'], start: first, end: second + 7200, holdings: { 'BTC-USD': { qty: [10], avgCost: [100] } } });
    const bars = barsAt(Array.from({ length: 24 }, (_, i) => Date.UTC(2024, 10, 3, 1) / 1000 + i * 300));
    const model = layFeed(prepareFeed(f, chartClock('5min', 'America/New_York'), '5min'), bars, 'BTC-USD', null);
    const at2 = barIndexAt(bars, Date.UTC(2024, 10, 3, 2) / 1000);
    expect([...model.fillBar]).toEqual([at2, at2]);
    expect(openBracketAt(model, at2)).toBeNull();
    expect(readoutAt(model, at2)!.asOf).not.toBeNull();
    // With a row for both it stands.
    const both = { ...f, ledger: { time: [first, second], equity: [1, 1] }, holdings: { 'BTC-USD': { qty: [10, 20], avgCost: [100, 110] } } };
    expect(openBracketAt(layFeed(prepareFeed(both, chartClock('5min', 'America/New_York'), '5min'), bars, 'BTC-USD', null), at2)).toMatchObject({ qty: 20, price: 110 });
  });

  it('goes with a fill from before the first bar, which has no marker or tick of its own', () => {
    const model = lay(thinned([at(0), at(1)], at(0), { start: at(2), end: at(4) }), tape(CLOSES).slice(2, 5));
    expect(openBracketAt(model, 0)).toBeNull();
    expect(model.fills).toEqual([]);
    expect([...timelineMarks(model).fillBar]).toEqual([]);
    // The ticks that are left keep their own side and symbol.
    const sold = lay(feed({ start: at(4), end: at(9) }), tape(CLOSES).slice(4));
    expect(timelineMarks(sold)).toMatchObject({ fillBar: Int32Array.of(0, 2, 4, 5), fillSide: Int8Array.of(1, -1, -1, 1), fillMine: Uint8Array.of(0, 1, 1, 1) });
  });

  it('stays through a split after the end, which only the bars have', () => {
    const start = Date.UTC(2024, 0, 2, 14, 30) / 1000;
    const f = thinned([start], start, { interval: '5min', start, end: start + 90, splits: { symbol: [0], time: [start + 120], ratio: [2] } });
    const model = layFeed(prepareFeed(f, chartClock('5min', 'America/New_York'), '5min'), barsAt([Date.UTC(2024, 0, 2, 9, 30) / 1000], () => 50), 'AAPL');
    expect(openBracketAt(model, 0)).toMatchObject({ qty: 10, price: 50 });
    expect(readoutAt(model, 0)!.asOf).toBeNull();
  });

  it('goes with a split later in the row\'s own bar, and the figures say when they are from', () => {
    const start = Date.UTC(2024, 0, 2, 14, 30) / 1000;
    const f = thinned([start], start, { interval: '1hour', start, end: start + 3600, splits: { symbol: [0], time: [start + 600], ratio: [2] } });
    const model = layFeed(prepareFeed(f, chartClock('1hour', 'America/New_York'), '1hour'), barsAt([Date.UTC(2024, 0, 2, 9, 30) / 1000], () => 50), 'AAPL');
    expect(openBracketAt(model, 0)).toBeNull();
    expect(readoutAt(model, 0)!.asOf).toBe(model.prepared.ledgerTime[0]);
  });

  it('goes with a split the row is from before, until a row on the new shares', () => {
    const f = thinned([at(1)], at(1), { splits: { symbol: [0], time: [at(3)], ratio: [2] } });
    const bars = barsAt(CLOSES.map((_, i) => D0 + i * DAY), (i) => (i < 3 ? 100 : 50));
    const raw = (g: ReplayFeed) => layFeed(prepareFeed(g, chartClock('1day', 'America/New_York'), '1day'), bars, 'AAPL', null, 'raw');
    expect(openBracketAt(raw(f), 2)).toMatchObject({ qty: 10, price: 100 });
    expect(openBracketAt(raw(f), 3)).toBeNull();
    const kept = { ...f, ledger: { time: [at(1), at(3)], equity: [1, 1] }, holdings: { AAPL: { qty: [10, 20], avgCost: [100, 50] } } };
    expect(openBracketAt(raw(kept), 3)).toMatchObject({ qty: 20, price: 50 });
  });
});

describe('bars less their dividends', () => {
  const laid = (f: ReplayFeed, symbol = 'AAPL') => layFeed(prepareFeed(f, chartClock('1day', 'America/New_York'), '1day'), tape(CLOSES), symbol, null, 'dividend_adjusted');
  const trade = { symbol: [0], openTime: [at(2)], closeTime: [at(4)], side: [1], entry: [125], exit: [140], ret: [0.12] };

  it('get no closed trade from an account whose first row, after it, does not fit them, or that has none to check', () => {
    const f = (mark: number) => traded([], { ledger: { time: [at(8)], equity: [1] }, holdings: { AAPL: { qty: [0], mark: [mark] } }, trades: trade });
    expect(laid(f(147)).closed).toEqual([]);
    expect(laid(f(118)).closed).toHaveLength(1);
    const bare = laid(traded([], { ledger: { time: [], equity: [] }, trades: trade }));
    expect([bare.closed, bare.leftOutFrom]).toEqual([[], [4]]);
  });

  it('say nothing of prices for a symbol the account has no position or trade in', () => {
    expect(readoutAt(laid(feed(), 'TSLA'), 5)).toMatchObject({ position: null, pricesOff: false });
  });
});

describe('accounts one after another', () => {
  /**
   * A backtest over bars 1 to 6, holding 10 AAPL from bar 2 in a trade still
   * open where it stops; no account over bars 7 to 9; paper from bar 10 to 15,
   * on a tenth of the cash, holding 5 from bar 12 with no trade of its own
   * sent. Its last row is provisional.
   */
  const closes = Array.from({ length: 16 }, () => 100);
  const rows = [1, 2, 3, 4, 5, 6, 10, 11, 12, 13, 14, 15];
  const two = (over: Partial<ReplayFeed> = {}): ReplayFeed => ({
    title: 'Backtest then paper', interval: '1day', currency: 'USD', start: at(1), end: at(15), symbols: ['AAPL'],
    stretches: [{ label: 'Backtest', start: at(1), end: at(6), muted: true }, { label: 'Paper', start: at(10), end: at(15) }],
    fills: { time: [at(2), at(12)], symbol: [0, 0], qty: [10, 5] },
    ledger: {
      time: rows.map(at),
      equity: [10000, 10500, 11000, 10000, 10200, 10300, 1000, 1100, 990, 1050, 1080, 1200],
      realized: [0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 3, 3],
    },
    holdings: { AAPL: { qty: [0, 10, 10, 10, 10, 10, 0, 0, 5, 5, 5, 5], avgCost: [null, 100, 100, 100, 100, 100, null, null, 100, 100, 100, 100], mark: rows.map(() => 100) } },
    trades: { symbol: [0], openTime: [at(2)], closeTime: [null], side: [1], entry: [100], exit: [null], ret: [null] },
    open: { since: at(15), asOf: at(15), refresh: 60 },
    ...over,
  });
  const model = () => lay(two(), tape(closes));

  it('tells which stretch a bar is in, and none in the gap', () => {
    const m = model();
    expect([1, 6, 7, 9, 10, 15].map((i) => stretchAt(m, i))).toEqual([0, 0, -1, -1, 1, 1]);
    expect(stretchAt(lay(), 3)).toBe(-1);
  });

  it('measures change, peak and drawdown from each stretch\'s own first row', () => {
    const m = model();
    expect(readoutAt(m, 4)).toMatchObject({ equity: 10000, change: 0, drawdown: 10000 / 11000 - 1 });
    const paper = readoutAt(m, 12)!;
    expect(paper).toMatchObject({ equity: 990, change: -10, realized: 0 });
    expect(paper.changePct).toBeCloseTo(-0.01);
    // Against the backtest's peak it would read -91%.
    expect(paper.drawdown).toBeCloseTo(990 / 1100 - 1);
    expect(readoutAt(m, 13)?.realized).toBe(3);
  });

  it('shows no account in the gap', () => {
    const m = model();
    for (const i of [7, 8, 9]) {
      expect(readoutAt(m, i)).toBeNull();
      expect(openBracketAt(m, i)).toBeNull();
    }
  });

  it('draws no open line from one account into the next', () => {
    const m = model();
    expect(openBracketAt(m, 4)).toMatchObject({ side: 1, qty: 10, price: 100 });
    // Paper holds AAPL too, but the open trade is the backtest's.
    expect(readoutAt(m, 12)?.position?.qty).toBe(5);
    expect(openBracketAt(m, 12)).toBeNull();
  });

  it('checks each account\'s prices on their own', () => {
    // The backtest's marks are 4% off the chart's bars, paper's on them, each with a trade that closed.
    const f = two({
      holdings: { AAPL: { qty: [0, 10, 10, 10, 10, 10, 0, 0, 5, 5, 5, 5], avgCost: [null, 104, 104, 104, 104, 104, null, null, 100, 100, 100, 100], mark: rows.map((b) => (b < 10 ? 104 : 100)) } },
      trades: { symbol: [0, 0], openTime: [at(2), at(12)], closeTime: [at(4), at(14)], side: [1, 1], entry: [104, 100], exit: [104, 100], ret: [0, 0] },
    });
    const m = layFeed(prepareFeed(f, chartClock('1day', 'America/New_York'), '1day'), tape(closes), 'AAPL', null, 'dividend_adjusted');
    expect(m.closed.map((c) => c.exitBar)).toEqual([14]);
    expect(openBracketAt(m, 3)).toBeNull();
    expect(openBracketAt(m, 13)).toMatchObject({ price: 100 });
    expect([4, 13, 15].map((i) => readoutAt(m, i)!.pricesOff)).toEqual([true, false, false]);
  });

  it('takes no price check over from the account before', () => {
    const mark = rows.map((b) => (b < 10 ? 200 : null));
    const m = lay(two({ holdings: { AAPL: { qty: rows.map(() => 5), mark } } }), tape(closes));
    expect([...m.pricesFit]).toEqual(rows.map((b) => (b < 10 ? 0 : 1)));
  });

  it('bands the timeline by stretch, its drawdown each stretch\'s own', () => {
    const marks = timelineMarks(model());
    expect(marks.bands).toEqual([{ lo: 1, hi: 6, label: 'Backtest', muted: true }, { lo: 10, hi: 15, label: 'Paper', muted: false }]);
    expect(marks.dd[8]).toBeCloseTo(990 / 1100 - 1);
    expect(timelineMarks(lay()).bands).toBeUndefined();
  });

  it('marks rows from the open account\'s `since` on as provisional', () => {
    const m = model();
    expect(readoutAt(m, 15)?.provisional).toBe(true);
    expect(readoutAt(m, 14)?.provisional).toBeUndefined();
    expect(readoutAt(lay(two({ open: undefined }), tape(closes)), 15)?.provisional).toBeUndefined();
  });
});

describe('an account whose first bar it shares with the one before', () => {
  // A minute feed on hourly bars: the backtest runs 09:30 to 09:39, paper from 09:45, first recorded at 10:30.
  const ny = (hhmm: string) => Date.parse(`2024-01-08T${hhmm}:00Z`) / 1000 + 5 * 3600;
  const wall = (hhmm: string) => Date.parse(`2024-01-08T${hhmm}:00Z`) / 1000;
  const f: ReplayFeed = {
    title: 'Run', interval: '1min', currency: 'USD', start: ny('09:30'), end: ny('11:45'), symbols: ['AAPL'],
    stretches: [{ label: 'Backtest', start: ny('09:30'), end: ny('09:39') }, { label: 'Paper', start: ny('09:45'), end: ny('11:45') }],
    fills: { time: [], symbol: [], qty: [] },
    ledger: { time: [ny('09:30'), ny('10:30'), ny('11:30')], equity: [100000, 1000, 1010] },
  };
  const m = layFeed(prepareFeed(f, chartClock('1min', 'America/New_York'), '1hour'), barsAt(['09:30', '10:30', '11:30'].map(wall)), 'AAPL');

  it('shows the account the bar ends in, with no record yet, never the last one\'s', () => {
    expect(stretchAt(m, 0)).toBe(1);
    expect(readoutAt(m, 0)).toBeNull();
    expect(readoutAt(m, 1)).toMatchObject({ equity: 1000, change: 0 });
  });
});
