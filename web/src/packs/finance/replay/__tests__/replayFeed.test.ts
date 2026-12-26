// @vitest-environment node
import { describe, expect, it, vi } from 'vitest';
import type { ReplayFeed } from '../replayFeed';

const { load } = vi.hoisted(() => ({ load: vi.fn() }));
vi.mock('virtual:packs/filePanel', () => ({
  default: [{ pack: 'runs', part: { tabs: {}, bodies: {}, sources: [{ kind: 'chart', name: 'backtest', load }] } }],
}));

import { INTERVALS } from '@/lib/bars/chartConstants';
import { TabFeedNotFound, TabSourceMissing } from '@/lib/tabSources';
import { loadReplayFeed, ReplayFeedInvalid, replayFeedRetryable, validateReplayFeed } from '../replayFeed';

const FEED: ReplayFeed = {
  title: 'Run', interval: '1day', start: 0, end: 1, symbols: ['AAPL'],
  fills: { time: [], symbol: [], qty: [] }, ledger: { time: [], equity: [] },
};

/** A feed whole in every part the contract names. */
const full = (): ReplayFeed => ({
  title: 'Run', interval: '1day', currency: 'USD', start: 100, end: 300, symbols: ['AAPL', 'MSFT'],
  fills: { time: [100, 200, 200], symbol: [0, 1, 0], qty: [10, -3, -10] },
  ledger: { time: [100, 200, 300], equity: [1000, 1040, 1045], cash: [500, null, 1045], realized: [0, 48, null], income: [0, -8, null] },
  holdings: { AAPL: { qty: [10, 0, 0], avgCost: [50, null, null], unrealized: [0, 0, null], ret: [0, null, null], mark: [50, 55, null] } },
  trades: { symbol: [0, 1], openTime: [100, 200], closeTime: [200, null], side: [1, -1], entry: [50, 20], exit: [55, null], ret: [0.09, null] },
  splits: { symbol: [1], time: [250], ratio: [0.1] },
  notes: ['thinned'],
});

describe('a feed checked at the boundary', () => {
  const problem = (mutate: (f: Record<string, unknown> & ReplayFeed) => void) => {
    const f = full() as Record<string, unknown> & ReplayFeed;
    mutate(f);
    try {
      validateReplayFeed(f);
    } catch (error) {
      expect(error).toBeInstanceOf(ReplayFeedInvalid);
      return (error as ReplayFeedInvalid).problem;
    }
    return null;
  };

  it('passes a whole feed through as it is, extra fields and all', () => {
    const f = { ...full(), producer: { version: 3 }, fills: { ...full().fills, fee: [1, -1] } };
    expect(validateReplayFeed(f)).toBe(f);
    expect(problem(() => {})).toBeNull();
  });

  it('takes every chart interval and no other', () => {
    for (const { key } of INTERVALS) expect(problem((f) => { f.interval = key as ReplayFeed['interval']; })).toBeNull();
    expect(problem((f) => { (f as { interval: string }).interval = '1week'; })).toBe('interval "1week" is not a chart interval');
  });

  it('names a missing column', () => {
    expect(problem((f) => { delete (f.fills as Partial<ReplayFeed['fills']>).qty; })).toBe('fills.qty is missing');
    expect(problem((f) => { delete (f as Partial<ReplayFeed>).ledger; })).toBe('ledger is missing');
  });

  it('names a number that is not finite', () => {
    expect(problem((f) => { f.ledger.equity[1] = NaN; })).toBe('ledger.equity[1] is not a finite number');
    expect(problem((f) => { (f.fills.qty as unknown[])[0] = '10'; })).toBe('fills.qty[0] is not a finite number');
    expect(problem((f) => { f.start = Infinity; })).toBe('start is not a finite number');
    expect(problem((f) => { f.ledger.income![1] = Infinity; })).toBe('ledger.income[1] is not a finite number');
  });

  it('names times out of order', () => {
    expect(problem((f) => { f.ledger.time = [100, 300, 200]; })).toBe('ledger.time is not sorted at row 2');
    expect(problem((f) => { f.fills.time = [200, 100, 200]; })).toBe('fills.time is not sorted at row 1');
    expect(problem((f) => { f.start = 400; })).toBe('start is after end');
  });

  it('takes times in epoch seconds only, from 1970 to 2100', () => {
    expect(problem((f) => { f.end = 1e14; })).toBe('end is 100000000000000, not epoch seconds from 1970 to 2100');
    expect(problem((f) => { f.start = -1; })).toBe('start is -1, not epoch seconds from 1970 to 2100');
    expect(problem((f) => { f.fills.time = [100, 200, 1.7e12]; })).toBe('fills.time[2] is 1700000000000, not epoch seconds from 1970 to 2100');
    expect(problem((f) => { f.ledger.time = [100, 200, 4102444801]; })).toBe('ledger.time[2] is 4102444801, not epoch seconds from 1970 to 2100');
    expect(problem((f) => { f.end = 4102444800; })).toBeNull();
    expect(() => validateReplayFeed({ ...full(), end: 1e14 })).toThrow(ReplayFeedInvalid);
  });

  it('names a column shorter than its table', () => {
    expect(problem((f) => { f.holdings!.AAPL.qty = [10, 0]; })).toBe('holdings.AAPL.qty has 2 rows, ledger.time 3');
    expect(problem((f) => { f.holdings!.AAPL.mark = [50]; })).toBe('holdings.AAPL.mark has 1 rows, ledger.time 3');
    expect(problem((f) => { f.ledger.cash = [500]; })).toBe('ledger.cash has 1 rows, ledger.time 3');
    expect(problem((f) => { f.holdings!.AAPL.ret = [0, 0]; })).toBe('holdings.AAPL.ret has 2 rows, ledger.time 3');
    expect(problem((f) => { f.trades!.ret = [0.09]; })).toBe('trades.ret has 1 rows, trades.openTime 2');
    expect(problem((f) => { f.splits!.ratio = []; })).toBe('splits.ratio has 0 rows, splits.time 1');
  });

  it('names a symbol index outside the symbols', () => {
    expect(problem((f) => { f.fills.symbol[2] = 2; })).toBe('fills.symbol[2] is 2, not an index into symbols (2)');
    expect(problem((f) => { f.fills.symbol[0] = 0.5; })).toBe('fills.symbol[0] is 0.5, not an index into symbols (2)');
    expect(problem((f) => { f.trades!.symbol[1] = -1; })).toBe('trades.symbol[1] is -1, not an index into symbols (2)');
    expect(problem((f) => { f.splits!.symbol[0] = 2; })).toBe('splits.symbol[0] is 2, not an index into symbols (2)');
  });

  it('names a trade that closes before it opens, one with an exit and no close, and times out of order', () => {
    expect(problem((f) => { f.trades!.closeTime[0] = 99; })).toBe('trades.closeTime[0] is before its openTime');
    expect(problem((f) => { f.trades!.closeTime[0] = 100; })).toBeNull();
    expect(problem((f) => { f.trades!.closeTime[0] = null; })).toBe('trades.exit[0] is 55 on a trade with no closeTime');
    expect(problem((f) => { f.trades!.closeTime[0] = null; f.trades!.exit[0] = null; })).toBe('trades.ret[0] is 0.09 on a trade with no closeTime');
    expect(problem((f) => { f.trades!.closeTime[0] = 1.7e12; })).toBe('trades.closeTime[0] is 1700000000000, not epoch seconds from 1970 to 2100');
    expect(problem((f) => { f.trades!.openTime = [200, 100]; })).toBe('trades.openTime is not sorted at row 1');
    expect(problem((f) => { delete (f.trades as Partial<NonNullable<ReplayFeed['trades']>>).exit; })).toBe('trades.exit is missing');
  });

  it('takes a split ratio of any size above zero', () => {
    for (const ratio of [0.01, 1.5, 50]) expect(problem((f) => { f.splits!.ratio[0] = ratio; })).toBeNull();
    for (const ratio of [0, -2]) expect(problem((f) => { f.splits!.ratio[0] = ratio; })).toBe(`splits.ratio[0] is ${ratio}, not above zero`);
  });

  it('takes null only where the account may not know a figure', () => {
    expect(problem((f) => { (f.holdings!.AAPL.qty as unknown[])[1] = null; })).toBe('holdings.AAPL.qty[1] is not a finite number');
    expect(problem((f) => { (f.ledger.equity as unknown[])[0] = null; })).toBe('ledger.equity[0] is not a finite number');
    expect(problem((f) => { f.trades!.side[0] = 10; })).toBe('trades.side[0] is 10, not 1 or -1');
    expect(problem((f) => { f.ledger.cash![0] = Infinity; })).toBe('ledger.cash[0] is not a finite number');
  });

  it('takes holdings keyed by the names in symbols as written, and refuses any other key', () => {
    const hk = full().holdings!.AAPL;
    const fed = (key: string) => ({ ...full(), symbols: ['700.HK', 'MSFT'], holdings: { [key]: hk } });
    expect(validateReplayFeed(fed('700.HK'))).toEqual(fed('700.HK'));
    // The chart's spelling of a name in symbols is not that name.
    expect(() => validateReplayFeed(fed('0700.HK'))).toThrow('holdings.0700.HK is not a name in symbols');
    expect(problem((f) => { f.holdings = { ...f.holdings, TSLA: hk }; })).toBe('holdings.TSLA is not a name in symbols');
  });

  it('names two symbols that are one instrument in the chart\'s spelling', () => {
    expect(problem((f) => { f.symbols = ['AAPL', 'AAPL']; })).toBe('symbols[1] "AAPL" names the same symbol as symbols[0] "AAPL"');
    const f = { ...full(), symbols: ['700.HK', '0700.HK'], holdings: { '700.HK': full().holdings!.AAPL } };
    expect(() => validateReplayFeed(f)).toThrow('symbols[1] "0700.HK" names the same symbol as symbols[0] "700.HK"');
  });

  it('refuses through the loader with the first problem in its message, and is not asked again', async () => {
    load.mockResolvedValueOnce({ ...FEED, ledger: { time: [1], equity: [NaN] } });
    const error: unknown = await loadReplayFeed({ source: 'backtest', ref: 'run-12' }).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(ReplayFeedInvalid);
    expect((error as Error).message).toBe('Replay feed is malformed: ledger.equity[0] is not a finite number');
    expect(replayFeedRetryable(error)).toBe(false);
  });
});

describe('a failed load', () => {
  it('is asked again unless there is nothing there to find', () => {
    expect(replayFeedRetryable(new Error('Network Error'))).toBe(true);
    expect(replayFeedRetryable(new TabSourceMissing('nothing'))).toBe(false);
    expect(replayFeedRetryable(new TabFeedNotFound('run-404'))).toBe(false);
  });
});
