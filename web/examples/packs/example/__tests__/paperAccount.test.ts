import { beforeEach, describe, expect, it, vi } from 'vitest';

/**
 * The sample's source for the chart tab, through base's registry with only the
 * sample's file panel part loaded: finance is absent, so nothing else serves
 * one. The daily bars come from the API client, mocked.
 */

// The part imports the loader, which reads the parts on first use: filled in once both are loaded.
const { panelParts, get } = vi.hoisted(() => ({ panelParts: [] as { pack: string; part: object }[], get: vi.fn() }));
vi.mock('virtual:packs/filePanel', () => ({ default: panelParts }));
vi.mock('@/api/client', () => ({ api: { get } }));

import { loadTabFeed, TabFeedNotFound, tabSource } from '@/lib/tabSources';
import { validateReplayFeed } from '@/packs/finance/replay/replayFeed';
import { tradeDate } from '../paperAccount';
import filePanel from '../slots/filePanel';

panelParts.push({ pack: 'example', part: filePanel });

const offered = new Set(['example']);
const at = (iso: string) => Date.parse(`${iso}T00:00:00Z`) / 1000;
/** A daily bar as the endpoint stamps a US listing's: 00:00 New York of its trade date, in epoch ms. */
const bar = (iso: string, close: number, stamp = iso.slice(5, 7) >= '04' && iso.slice(5, 7) <= '10' ? 'T04:00:00Z' : 'T05:00:00Z') =>
  ({ time: Date.parse(`${iso}${stamp}`), open: close, high: close, low: close, close, volume: 1000 });
const answer = (data: object[], extra: object = {}) => ({ data: { symbol: 'AAPL', data, count: data.length, timezone: 'America/New_York', currency: 'USD', ...extra }, status: 200, headers: {} });
const load = (ref: string, signal?: AbortSignal) => loadTabFeed('chart', { source: 'example.paper', ref }, { offered, signal });

beforeEach(() => get.mockReset());

describe('the paper account', () => {
  it('asks the daily bars endpoint for its ref\'s window, with the chart\'s abort signal', async () => {
    get.mockResolvedValue(answer([bar('2024-01-10', 100)]));
    const signal = new AbortController().signal;
    await load('aapl:2024-01-01:2024-03-31', signal);
    expect(get).toHaveBeenCalledWith('/api/v1/market-data/daily/stocks/AAPL', { params: { from: '2024-01-01', to: '2024-03-31' }, signal });
  });

  it('buys on the first session from the 10th of each month and sells it all in a quarter\'s last month', async () => {
    get.mockResolvedValue(answer([
      bar('2024-01-09', 90), bar('2024-01-10', 100), bar('2024-01-11', 105),
      // No bar on Saturday the 10th: February's buy is on the 12th, the first session from it.
      bar('2024-02-09', 110), bar('2024-02-12', 120), bar('2024-03-11', 125), bar('2024-04-10', 130),
    ]));
    const feed = await load('AAPL:2024-01-01:2024-04-30');
    expect(feed.fills.qty).toEqual([10, 8, -18, 7]);
    expect(feed.fills.time).toEqual([at('2024-01-10'), at('2024-02-12'), at('2024-03-11'), at('2024-04-10')]);
    // Bought 1000 + 960 and sold for 2250; four fees, April's buy included, each taken off at its fill.
    expect(feed.ledger.realized!.at(-1)).toBe(2250 - 1960 - 4);
    expect(feed.holdings!.AAPL.qty).toEqual([0, 10, 10, 10, 18, 0, 7]);
    expect(feed.ledger.equity.at(-1)).toBeCloseTo(feed.ledger.cash!.at(-1)! + 7 * 130);
    expect(feed).toMatchObject({ title: 'Paper account · monthly buyer · AAPL', interval: '1day', currency: 'USD', symbols: ['AAPL'] });
  });

  it('keeps fees out of the average cost and takes each off realized P&L at its fill', async () => {
    get.mockResolvedValue(answer([bar('2024-01-10', 100), bar('2024-01-11', 105), bar('2024-02-12', 120), bar('2024-03-11', 125)]));
    const feed = await load('AAPL:2024-01-01:2024-03-31');
    // 10 at 100, then 8 at 120: an average of 1960 / 18, no fee in it.
    expect(feed.holdings!.AAPL.avgCost).toEqual([100, 100, 1960 / 18, null]);
    expect(feed.ledger.realized).toEqual([-1, -1, -2, -2 + 2250 - 1960 - 1]);
    expect(feed.ledger.cash).toEqual([10_000 - 1001, 10_000 - 1001, 10_000 - 1001 - 961, 10_000 - 1001 - 961 + 2249]);
  });

  it('sends the open position\'s figures and its trades finished, unrealized and realized adding up to the equity', async () => {
    get.mockResolvedValue(answer([
      bar('2024-01-10', 100), bar('2024-01-11', 105), bar('2024-02-12', 120), bar('2024-03-11', 125), bar('2024-04-10', 130), bar('2024-04-11', 143),
    ]));
    const { holdings, ledger, trades } = await load('AAPL:2024-01-01:2024-04-30');
    const { unrealized, ret } = holdings!.AAPL;
    expect(unrealized).toEqual([0, 50, 18 * 120 - 1960, 0, 0, 91]);
    expect(ret!.map((r) => r && Number(r.toFixed(6)))).toEqual([0, 0.05, 0.102041, null, 0, 0.1]);
    ledger.equity.forEach((e, r) => expect(e).toBeCloseTo(10_000 + ledger.realized![r]! + unrealized![r]!));
    // The first round trip takes its three fees off; the second is still open.
    expect(trades).toEqual({
      symbol: [0, 0], openTime: [at('2024-01-10'), at('2024-04-10')], closeTime: [at('2024-03-11'), null],
      side: [1, 1], entry: [1960 / 18, 130], exit: [125, null], ret: [(2250 - 1960 - 3) / 1960, null],
    });
  });

  it('sends what the pack that reads it takes', async () => {
    get.mockResolvedValue(answer([bar('2024-01-10', 100), bar('2024-02-12', 120), bar('2024-03-11', 125), bar('2024-04-10', 130)]));
    const feed = await load('AAPL:2024-01-01:2024-04-30');
    expect(validateReplayFeed(feed)).toBe(feed);
  });

  it('marks every row at the session\'s close, the chart\'s own', async () => {
    get.mockResolvedValue(answer([bar('2024-01-09', 90), bar('2024-01-10', 100), bar('2024-01-11', 105)]));
    expect((await load('AAPL:2024-01-01:2024-01-31')).holdings!.AAPL.mark).toEqual([90, 100, 105]);
  });

  it('dates each bar by its trade date, as the chart does, at UTC midnight', async () => {
    // 00:00 New York, and 21:00 New York the evening before, both stand for the 12th.
    expect(tradeDate(Date.parse('2024-02-12T05:00:00Z'), 'America/New_York')).toBe(at('2024-02-12'));
    expect(tradeDate(Date.parse('2024-02-12T02:00:00Z'), 'America/New_York')).toBe(at('2024-02-12'));
    expect(tradeDate(Date.parse('2024-07-12T01:00:00Z'), 'America/New_York')).toBe(at('2024-07-12'));
    // 00:00 Hong Kong is 16:00 UTC the day before.
    expect(tradeDate(Date.parse('2024-02-11T16:00:00Z'), 'Asia/Hong_Kong')).toBe(at('2024-02-12'));
    get.mockResolvedValue(answer([bar('2024-01-10', 100), bar('2024-02-12', 120, 'T02:00:00Z')]));
    expect((await load('AAPL:2024-01-01:2024-02-29')).ledger.time).toEqual([at('2024-01-10'), at('2024-02-12')]);
  });

  it('names no account where there are no bars, and passes a failed read on to be asked again', async () => {
    get.mockRejectedValueOnce(Object.assign(new Error('Request failed with status code 502'), { response: { status: 502 } }));
    await expect(load('AAPL:2024-01-01:2024-03-31')).rejects.toMatchObject({ response: { status: 502 } });
    get.mockRejectedValueOnce(Object.assign(new Error('Request failed with status code 404'), { response: { status: 404 } }));
    await expect(load('AAPL:2024-01-01:2024-03-31')).rejects.toBeInstanceOf(TabFeedNotFound);
    get.mockResolvedValueOnce(answer([]));
    await expect(load('AAPL:2024-01-01:2024-03-31')).rejects.toThrow(/No daily prices for AAPL/);
    get.mockResolvedValueOnce(answer([]));
    await expect(load('AAPL:2024-01-01:2024-03-31')).rejects.toBeInstanceOf(TabFeedNotFound);
  });

  it('passes an abort on as an abort', async () => {
    get.mockRejectedValueOnce(Object.assign(new Error('canceled'), { name: 'CanceledError' }));
    await expect(load('AAPL:2024-01-01:2024-03-31')).rejects.toMatchObject({ name: 'CanceledError' });
  });

  it('names no account for a ref it cannot read, and asks for nothing', async () => {
    await expect(load('AAPL')).rejects.toBeInstanceOf(TabFeedNotFound);
    await expect(load('AAPL:2024-02-30:2024-06-30')).rejects.toBeInstanceOf(TabFeedNotFound);
    await expect(load('AAPL:2023-01-01:2023-02-29')).rejects.toBeInstanceOf(TabFeedNotFound);
    await expect(load('AAPL:2024-13-01:2025-06-30')).rejects.toBeInstanceOf(TabFeedNotFound);
    expect(get).not.toHaveBeenCalled();
  });
});

describe('the sample as a replay source', () => {
  it('is served by name while the sample is offered', () => {
    expect(tabSource('chart', 'example.paper', offered)?.name).toBe('example.paper');
    expect(tabSource('chart', 'example.paper', new Set<string>())).toBeUndefined();
  });
});
