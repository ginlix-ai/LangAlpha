// @vitest-environment node
import { beforeEach, describe, expect, it, vi } from 'vitest';

// Mock the shared API client at the module boundary (the repo pattern —
// there is no global fetch/network mock).
const apiMock = vi.hoisted(() => ({ get: vi.fn() }));
vi.mock('@/api/client', () => ({ api: apiMock }));

import { BarsNotAvailableError, fetchBarsSeries, headerToMeta, rowsToChartBars } from '../barsClient';

const sampleResponse = {
  series: {
    header: {
      instrument_key: 'AAPL',
      schema: 'ohlcv-1m',
      price_currency: 'USD',
      display_decimals: 2,
      ts_unit: 'ms',
      watermark: 1700000000000,
      revision: 3,
    },
    records: [
      {
        time: Date.UTC(2025, 0, 2, 15, 30),
        ts_event: Date.UTC(2025, 0, 2, 15, 30),
        open: 1,
        high: 2,
        low: 0.5,
        close: 1.5,
        volume: 100,
        is_final: true,
      },
    ],
  },
  page: { next_cursor: null, has_more: false },
  cache: { cached: true, cache_key: 'k' },
};

beforeEach(() => {
  apiMock.get.mockReset();
});

describe('fetchBarsSeries', () => {
  it('parses the series envelope and forwards schema/after/asset_class params', async () => {
    apiMock.get.mockResolvedValueOnce({ data: sampleResponse });

    const res = await fetchBarsSeries('AAPL', 'ohlcv-1m', { after: 1700000000000, assetClass: 'index' });

    expect(res.series.records).toHaveLength(1);
    expect(res.page.has_more).toBe(false);
    expect(res.cache.cached).toBe(true);

    const [url, cfg] = apiMock.get.mock.calls[0];
    expect(url).toBe('/api/v1/market-data/bars/AAPL');
    expect(cfg.params).toEqual({ schema: 'ohlcv-1m', after: '1700000000000', asset_class: 'index' });
  });

  it('omits after/before/asset_class when not provided', async () => {
    apiMock.get.mockResolvedValueOnce({ data: sampleResponse });
    await fetchBarsSeries('AAPL', 'ohlcv-1d');
    expect(apiMock.get.mock.calls[0][1].params).toEqual({ schema: 'ohlcv-1d' });
  });

  it('throws BarsNotAvailableError on a 404 (endpoint not deployed)', async () => {
    apiMock.get.mockRejectedValueOnce({ response: { status: 404 } });
    await expect(fetchBarsSeries('AAPL', 'ohlcv-1m')).rejects.toBeInstanceOf(BarsNotAvailableError);
  });

  it('throws BarsNotAvailableError on a network error (no response)', async () => {
    apiMock.get.mockRejectedValueOnce(new Error('Network Error'));
    await expect(fetchBarsSeries('AAPL', 'ohlcv-1m')).rejects.toBeInstanceOf(BarsNotAvailableError);
  });

  it('treats a malformed body as unavailable', async () => {
    apiMock.get.mockResolvedValueOnce({ data: { nope: true } });
    await expect(fetchBarsSeries('AAPL', 'ohlcv-1m')).rejects.toBeInstanceOf(BarsNotAvailableError);
  });

  it('re-throws non-404 HTTP errors untouched (no false fallback)', async () => {
    const err = { response: { status: 500 } };
    apiMock.get.mockRejectedValueOnce(err);
    await expect(fetchBarsSeries('AAPL', 'ohlcv-1m')).rejects.toBe(err);
  });
});

describe('rowsToChartBars', () => {
  const ET = 'America/New_York';

  it('maps records to chart bars, sorts and dedupes by time (first wins)', () => {
    const bars = rowsToChartBars([
      { time: Date.UTC(2025, 0, 2, 15, 31), open: 2, high: 3, low: 1, close: 2.5, volume: 10 },
      { time: Date.UTC(2025, 0, 2, 15, 30), open: 1, high: 2, low: 0.5, close: 1.5, volume: 5 },
      { time: Date.UTC(2025, 0, 2, 15, 30), open: 9, high: 9, low: 9, close: 9, volume: 1 },
    ], ET);
    expect(bars).toHaveLength(2);
    expect(bars[0].time).toBeLessThan(bars[1].time);
    expect(bars[0].close).toBe(1.5);
  });

  it('returns [] for nullish input', () => {
    expect(rowsToChartBars(undefined, ET)).toEqual([]);
    expect(rowsToChartBars(null, ET)).toEqual([]);
  });

  it('falls back to ts_event when time is absent', () => {
    const bars = rowsToChartBars([
      { ts_event: Date.UTC(2025, 0, 2, 15, 30), open: 1, high: 1, low: 1, close: 1, volume: 1 },
    ], ET);
    expect(bars).toHaveLength(1);
    expect(bars[0].time).toBeGreaterThan(0);
  });

  it('encodes bar times in the venue wall clock, not ET', () => {
    // 01:30 UTC = 09:30 HKT — the HK session open.
    const hkOpenUtc = Date.UTC(2025, 0, 2, 1, 30);
    const [bar] = rowsToChartBars(
      [{ time: hkOpenUtc, open: 1, high: 1, low: 1, close: 1, volume: 1 }],
      'Asia/Hong_Kong',
    );
    // Chart fake-UTC must read back as the HK wall clock: Jan 2, 09:30.
    expect(new Date(bar.time * 1000).toISOString()).toBe('2025-01-02T09:30:00.000Z');
  });

  it('keeps a daily bar anchored at venue midnight on its own trading date', () => {
    // The off-by-one regression pin: a daily bar stamped midnight-venue-local
    // (16:00 UTC the previous day for HKT) must chart under its trading date.
    const hkMidnightUtc = Date.UTC(2025, 6, 2, 16, 0); // = 2025-07-03 00:00 HKT
    const [bar] = rowsToChartBars(
      [{ time: hkMidnightUtc, open: 1, high: 1, low: 1, close: 1, volume: 1 }],
      'Asia/Hong_Kong',
    );
    expect(new Date(bar.time * 1000).toISOString().slice(0, 10)).toBe('2025-07-03');
  });

  describe('US daily bars, dated by trade date', () => {
    // 21:00 New York the evening before (EST, UTC-5) and 00:00 of the day.
    const evening = (isoDay: string) => Date.parse(`${isoDay}T21:00:00-05:00`);
    const midnight = (isoDay: string) => Date.parse(`${isoDay}T00:00:00-05:00`);
    const row = (time: number, close: number) => ({ time, open: close, high: close, low: close, close, volume: 1 });
    const days = (bars: { time: number }[]) => bars.map((b) => new Date(b.time * 1000).toISOString().slice(0, 10));

    it('places a bar stamped 21:00 the evening before and one stamped at midnight on the same trade date', () => {
      const [a] = rowsToChartBars([row(evening('2026-12-09'), 1)], ET, { usTradeDate: true });
      const [b] = rowsToChartBars([row(midnight('2026-12-10'), 1)], ET, { usTradeDate: true });
      expect(a.time).toBe(b.time);
      expect(days([a])).toEqual(['2026-12-10']);
    });

    it('keeps consecutive days apart when their stamps are mixed', () => {
      // Wednesday at midnight, Thursday at Wednesday 21:00: two bars, two days.
      const bars = rowsToChartBars([row(midnight('2026-12-09'), 1), row(evening('2026-12-09'), 2)], ET, { usTradeDate: true });
      expect(days(bars)).toEqual(['2026-12-09', '2026-12-10']);
      expect(bars.map((b) => b.close)).toEqual([1, 2]);
    });

    it('never dates a bar on a Sunday', () => {
      // Monday's bar stamped Sunday 21:00, beside Friday's at midnight.
      const bars = rowsToChartBars([row(midnight('2026-12-04'), 1), row(evening('2026-12-06'), 2)], ET, { usTradeDate: true });
      expect(days(bars)).toEqual(['2026-12-04', '2026-12-07']);
      expect(bars.every((b) => new Date(b.time * 1000).getUTCDay() !== 0)).toBe(true);
    });

    it('leaves intraday bars at their own time', () => {
      const [bar] = rowsToChartBars([row(evening('2026-12-09'), 1)], ET);
      expect(new Date(bar.time * 1000).toISOString()).toBe('2026-12-09T21:00:00.000Z');
    });
  });
});

describe('headerToMeta', () => {
  it('normalizes header + cache into LoaderMeta', () => {
    expect(headerToMeta(sampleResponse.series.header, sampleResponse.cache)).toMatchObject({
      watermark: 1700000000000,
      currency: 'USD',
      displayDecimals: 2,
      revision: 3,
      cached: true,
    });
  });

  it('coerces a string watermark and tolerates a missing header', () => {
    expect(headerToMeta({ watermark: '123' }).watermark).toBe(123);
    expect(headerToMeta(null).watermark).toBeNull();
  });

  it('reads the market phase from the cache block (the /bars wire location)', () => {
    const meta = headerToMeta({ watermark: 1 }, { cached: false, cache_key: null, market_phase: 'closed' });
    expect(meta.marketPhase).toBe('closed');
    expect(headerToMeta({ watermark: 1 }, { cached: false, cache_key: null }).marketPhase).toBeNull();
  });

  it('reads next_change_at from the cache block, null when absent or non-numeric', () => {
    const cache = { cached: false, cache_key: null, next_change_at: 1_800_000_000_000 };
    expect(headerToMeta({ watermark: 1 }, cache).nextChangeAt).toBe(1_800_000_000_000);
    expect(headerToMeta({ watermark: 1 }, { cached: false, cache_key: null }).nextChangeAt).toBeNull();
    expect(
      headerToMeta({ watermark: 1 }, { cached: false, cache_key: null, next_change_at: null }).nextChangeAt,
    ).toBeNull();
  });

  it('carries the revision and adjustment basis a live chart checks each poll against', () => {
    const meta = headerToMeta({ watermark: 1, revision: 4, price_treatment: 'split_adjusted' });
    expect(meta.revision).toBe(4);
    expect(meta.priceTreatment).toBe('split_adjusted');
    expect(headerToMeta({ watermark: 1 }).priceTreatment).toBeUndefined();
  });

  it('carries the measured freshness from the cache block, so a delta poll re-labels the chart', () => {
    const freshness = {
      expected_latest: 1_800_000_060_000, actual_latest: 1_800_000_000_000, lag_s: 60,
      label: 'delayed', measured: true, source: 'stub-pub', interval: '1min', closed: false,
    } as const;
    expect(headerToMeta({ watermark: 1 }, { cached: false, cache_key: null, freshness }).freshness).toEqual(freshness);
    expect(headerToMeta({ watermark: 1 }, { cached: false, cache_key: null }).freshness).toBeNull();
  });
});
