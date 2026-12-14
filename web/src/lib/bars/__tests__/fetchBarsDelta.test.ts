// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from 'vitest';

// Both the protocol client (fetchBarsSeries) and the legacy loader
// (fetchStockData) go through the shared API client — mock it once and route
// by URL. Supabase is imported at api.ts module scope.
const apiMock = vi.hoisted(() => ({ get: vi.fn(), defaults: { baseURL: '' } }));
vi.mock('@/api/client', () => ({ api: apiMock }));
vi.mock('@/lib/supabase', () => ({ supabase: null }));

import { fetchBarsDelta } from '../chartDataLoaders';
import { utcMsToChartSec } from '@/lib/utils';

const protocolResponse = {
  series: {
    header: {
      instrument_key: 'AAPL',
      schema: 'ohlcv-1m',
      price_currency: 'USD',
      display_decimals: 2,
      watermark: 1700000000000,
    },
    records: [{ time: Date.UTC(2025, 0, 2, 15, 30), open: 1, high: 2, low: 0.5, close: 1.5, volume: 100 }],
  },
  page: { next_cursor: null, has_more: false },
  cache: { cached: false, cache_key: null },
};

const legacyBar = { time: Date.UTC(2025, 0, 2, 15, 30), open: 1, high: 2, low: 0.5, close: 1.5, volume: 100 };

beforeEach(() => {
  apiMock.get.mockReset();
});

describe('fetchBarsDelta', () => {
  it('hits the protocol endpoint with after= and returns source=protocol', async () => {
    apiMock.get.mockResolvedValueOnce({ data: protocolResponse });

    const res = await fetchBarsDelta('AAPL', '1min', 1699999999999);

    expect(res.source).toBe('protocol');
    expect(res.bars).toHaveLength(1);
    expect(res.meta.watermark).toBe(1700000000000);
    expect(res.meta.currency).toBe('USD');

    const [url, cfg] = apiMock.get.mock.calls[0];
    expect(url).toBe('/api/v1/market-data/bars/AAPL');
    expect(cfg.params.schema).toBe('ohlcv-1m');
    expect(cfg.params.after).toBe('1699999999999');
  });

  it.each([
    ['COMP', 'equity'],
    ['^IXIC', 'index'],
  ])('keeps the initial route for %s when polling by watermark', async (symbol, assetClass) => {
    apiMock.get.mockResolvedValueOnce({ data: protocolResponse });
    await fetchBarsDelta(symbol, '1min', 1700000000000);
    expect(apiMock.get.mock.calls[0][1].params.asset_class).toBe(assetClass);
  });

  it('falls back to one legacy full re-fetch on 404 (source=legacy)', async () => {
    apiMock.get
      .mockRejectedValueOnce({ response: { status: 404 } }) // protocol /bars/
      .mockResolvedValueOnce({ data: { data: [legacyBar], watermark: 1700000000050 } }); // legacy /intraday/

    const res = await fetchBarsDelta('AAPL', '1min', 1700000000000);

    expect(res.source).toBe('legacy');
    expect(res.bars).toHaveLength(1);
    expect(res.meta.watermark).toBe(1700000000050);
    expect(apiMock.get).toHaveBeenCalledTimes(2);
    expect(apiMock.get.mock.calls[0][0]).toContain('/bars/');
    expect(apiMock.get.mock.calls[1][0]).toContain('/intraday/');
  });

  it('maps 1day → ohlcv-1d and sends no after when watermark is null', async () => {
    apiMock.get.mockResolvedValueOnce({ data: protocolResponse });
    await fetchBarsDelta('AAPL', '1day', null);
    expect(apiMock.get.mock.calls[0][1].params.schema).toBe('ohlcv-1d');
    expect(apiMock.get.mock.calls[0][1].params.after).toBeUndefined();
  });
});

describe('fetchBarsDelta daily bars', () => {
  const row = (time: number) => ({ time, open: 1, high: 1, low: 1, close: 1, volume: 1 });
  const daily = async (symbol: string, times: number[]) => {
    apiMock.get.mockResolvedValueOnce({ data: { ...protocolResponse, series: { header: {}, records: times.map(row) } } });
    return (await fetchBarsDelta(symbol, '1day', null)).bars.map((b) => b.time);
  };
  it.each([['BTCUSD', 'BTC-USD.CRYPTO'], ['EURUSD', 'EURUSD.FX']])('aligns %s after a legacy seed', async (symbol, key) => {
    const time = Date.UTC(2026, 11, 9);
    apiMock.get.mockRejectedValueOnce({ response: { status: 404 } })
      .mockResolvedValueOnce({ data: { data: [row(time)], timezone: 'UTC' } })
      .mockResolvedValueOnce({ data: { series: { header: { instrument_key: key }, records: [row(time)] } } });
    const seed = await fetchBarsDelta(symbol, '1day', null);
    const delta = await fetchBarsDelta(symbol, '1day', time);
    expect(seed.bars[0].tradeDay).toBe(time / 1000);
    expect(delta.bars).toEqual(seed.bars);
  });

  it('keeps the UTC session on protocol and fallback daily bars only', async () => {
    const time = Date.UTC(2026, 11, 9);
    const record = { ts_event: time, open: 1, high: 1, low: 1, close: 1, volume: 1 };
    const data = { ...protocolResponse, series: { header: {}, records: [record] } };
    apiMock.get.mockResolvedValueOnce({ data })
      .mockRejectedValueOnce({ response: { status: 404 } })
      .mockResolvedValueOnce({ data: { data: [row(time)], timezone: 'UTC' } })
      .mockResolvedValueOnce({ data });
    const protocol = await fetchBarsDelta('BTC-USD', '1day', time);
    const legacy = await fetchBarsDelta('BTC-USD', '1day', time);
    expect(protocol.bars[0]).toMatchObject({ time: Date.UTC(2026, 11, 8, 19) / 1000, tradeDay: time / 1000 });
    expect(legacy.bars).toEqual(protocol.bars);
    expect(apiMock.get.mock.calls[2][1].params.from).toBe('2026-12-09');
    expect((await fetchBarsDelta('BTC-USD', '1min', time)).bars[0]).not.toHaveProperty('tradeDay');
  });

  const days = (times: number[]) => times.map((t) => new Date(t * 1000).toISOString().slice(0, 10));

  it('keeps a crypto pair\'s daily stamps across both DST changes: one bar a day, no US roll', async () => {
    // Stamped at 00:00 UTC, which is 19:00 or 20:00 in New York, the clock a
    // pair falls back to. The US 20:00 roll moved summer days alone forward,
    // so 2026-11-01 and 11-02 fell on one day and 2026-03-08 left a gap.
    const stamps = ['2026-03-07', '2026-03-08', '2026-03-09', '2026-10-31', '2026-11-01', '2026-11-02', '2026-11-03']
      .map((d) => Date.parse(`${d}T00:00:00Z`));
    const expected = stamps.map((ms) => utcMsToChartSec(ms, 'America/New_York'));
    for (const symbol of ['BTC-USD', 'X:BTCUSD']) {
      const times = await daily(symbol, stamps);
      expect(times).toEqual(expected);
      expect(new Set(days(times)).size).toBe(stamps.length);
    }
  });

  it('keeps an FX pair\'s daily stamp', async () => {
    const ms = Date.parse('2026-07-15T00:00:00Z');
    expect(await daily('EURUSD=X', [ms])).toEqual([utcMsToChartSec(ms, 'America/New_York')]);
  });

  it('dates a US listing\'s daily bar by its trade date, and leaves an index and an Asian listing as stamped', async () => {
    // A US listing's bar stamped 21:00 the evening before is the next trade date's.
    expect(days(await daily('ACME', [Date.parse('2026-12-09T21:00:00-05:00')]))).toEqual(['2026-12-10']);
    // An index's 01:00 New York stamp keeps its date and its time.
    const indexMs = Date.parse('2026-12-09T01:00:00-05:00');
    expect(await daily('^GSPC', [indexMs])).toEqual([utcMsToChartSec(indexMs, 'America/New_York')]);
    const hkMs = Date.parse('2026-12-09T00:00:00+08:00');
    expect(await daily('0700.HK', [hkMs])).toEqual([utcMsToChartSec(hkMs, 'Asia/Hong_Kong')]);
    const cnMs = Date.parse('2026-12-09T00:00:00+08:00');
    expect(await daily('600519.SH', [cnMs])).toEqual([utcMsToChartSec(cnMs, 'Asia/Shanghai')]);
  });
});
