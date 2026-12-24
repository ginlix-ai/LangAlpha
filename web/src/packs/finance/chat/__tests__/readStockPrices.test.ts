/**
 * The detail chart credits the series it draws: the tool may fill the intraday
 * bars from another publisher at another delay than the daily ones the card
 * draws, and says so in `chart_source` / `chart_freshness`.
 */
import { describe, expect, it } from 'vitest';
import { readStockPrices } from '../marketReaders';
import { dateStrInTz, utcMsToChartSec } from '@/lib/utils';

const daily = { label: 'live', measured: true, lag_s: 0, source: 'daily-vendor' };
const intraday = { label: 'delayed', measured: true, lag_s: 900, source: 'intraday-vendor' };
const OHLCV = [
  { date: '2026-07-13', close: 100 },
  { date: '2026-07-14', close: 101 },
];
const CHART = [
  { date: '2026-07-14 10:00:00', close: 100.5 },
  { date: '2026-07-14 11:00:00', close: 101 },
];

describe('readStockPrices places', () => {
  it('prints a CN fund at the tenth of a fen its listing quotes', () => {
    const ohlcv = [{ date: '2026-07-14', close: 4.092 }];
    expect(readStockPrices({ symbol: '510300.SH', price_currency: 'CNY', asset_class: 'fund', ohlcv }).places).toBe(3);
    expect(readStockPrices({ symbol: '510300.SH', price_currency: 'CNY', ohlcv }).places).toBe(2);
  });
});

describe('readStockPrices chart provenance', () => {
  it('credits the intraday series when the chart draws it', () => {
    const prices = readStockPrices({
      symbol: 'ACME', ohlcv: OHLCV, chart_ohlcv: CHART, chart_interval: '1hour',
      source: 'daily-vendor', freshness: daily, chart_source: 'intraday-vendor', chart_freshness: intraday,
    });
    expect(prices.chartSource).toBe('intraday-vendor');
    expect(prices.chartFreshness?.label).toBe('delayed');
    expect(prices.freshness?.label).toBe('live');
  });

  it('falls back to the daily series only when the chart draws it', () => {
    expect(readStockPrices({ symbol: 'ACME', ohlcv: OHLCV, source: 'daily-vendor', freshness: daily }).chartFreshness?.label)
      .toBe('live');
    expect(readStockPrices({ symbol: 'ACME', ohlcv: OHLCV, chart_ohlcv: CHART, freshness: daily }).chartFreshness)
      .toBeNull();
  });
});

describe('readStockPrices daily dating', () => {
  const NY = 'America/New_York';
  // Epoch stamps at 00:00 UTC, 19:00 or 20:00 in New York.
  const stamps = ['2026-10-31', '2026-11-01', '2026-11-02'].map((d) => Date.parse(`${d}T00:00:00Z`));
  const ohlcv = stamps.map((time, i) => ({ time, close: 100 + i }));

  it('keeps a crypto pair\'s daily stamps and calendar days, with no US roll', () => {
    const prices = readStockPrices({ symbol: 'BTC-USD', ohlcv });
    expect(prices.days.map((b) => b.time)).toEqual(stamps.map((ms) => utcMsToChartSec(ms, NY)));
    expect(prices.sent).toMatchObject({ first: dateStrInTz(stamps[0], NY), last: dateStrInTz(stamps[2], NY) });
  });

  it('dates a US listing\'s bar stamped 21:00 the evening before by its trade date', () => {
    const prices = readStockPrices({ symbol: 'ACME', ohlcv: [{ time: Date.parse('2026-12-09T21:00:00-05:00'), close: 100 }] });
    expect(prices.days.map((b) => new Date(b.time * 1000).toISOString())).toEqual(['2026-12-10T00:00:00.000Z']);
    expect(prices.sent?.last).toBe('2026-12-10');
  });
});
