import { artifactPanel } from '@/pages/ChatAgent/components/charts/panelArtifacts';
import i18n from 'i18next';
import { describe, expect, it } from 'vitest';
import { indexRows, readMarketMovers, readOptionsChain, readScreener, readStockPrices, sectorRows, unwrapMarketOverview } from '../marketReaders';

describe('market card units in new and saved messages', () => {
  it('uses the same prices, chart and display percentages with either payload', () => {
    const ohlcv = [{ date: '2026-01-05', close: 100 }, { date: '2026-01-06', close: 105 }];
    const data = { ohlcv, stats: { period_change_fraction: 0.05, volatility: 0.0125 } };
    const saved = { ohlcv, chart_ohlcv: ohlcv, stats: { period_change_pct: 5, volatility: 1.25 } };
    expect(readStockPrices({ symbol: 'ZZZZ', data })).toEqual(readStockPrices({ symbol: 'ZZZZ', ...saved }));
  });

  it('renders option moves once and keeps the exchange-local print time', () => {
    const data = [{ symbol: 'O:ZZZZ261120C00330000', session: { change_fraction: -0.208, last_updated: '2026-11-05T16:10:02' } }];
    const results = [{ ticker: data[0].symbol, session: { change_percent: -20.8, last_updated: '2026-11-05 16:10:02' } }];
    expect(readOptionsChain({ data })).toEqual(readOptionsChain({ results }));
  });

  it('restores the overview display units, sector session and freshness clock', () => {
    const view = unwrapMarketOverview({
      sector_date: '2026-06-05', sectors_in_progress: true,
      data: {
        indices: [{
          symbol: '^ZZZZ', ohlcv: [{ date: '2026-06-05', close: 105 }],
          stats: { period_change_fraction: -0.0125, volatility: 0.025 },
          freshness: { measured: true, label: 'live', actual_latest: '1970-01-01T00:00:05.000+00:00' },
        }],
        sectors: [{ sector: 'Energy', change_fraction: -0.008 }, { sector: 'Unknown', change_fraction: null }],
      },
    });
    expect(indexRows(view.indicesArtifact)[0]).toMatchObject({
      sym: '^ZZZZ', last: 105, changePct: -1.25, stats: { volatility: 2.5 }, freshness: { actual_latest: 5000 },
    });
    expect(view.sectorsArtifact).toMatchObject({ date: '2026-06-05', in_progress: true });
    const t = i18n.getFixedT('en-US');
    expect(sectorRows(view.sectorsArtifact, t)).toEqual(sectorRows({ sectors: [{ sector: 'Energy', changePercentage: -0.8 }] }, t));
  });

  it("names a sector in the reader's language, and one it does not know as it came", () => {
    const sectors = { sectors: [{ sector: 'Financial Services', changePercentage: 1 }, { sector: 'Shell Companies', changePercentage: 0 }] };
    expect(sectorRows(sectors, i18n.getFixedT('zh-CN')).map((r) => r.label)).toEqual(['金融服务', 'Shell Companies']);
    expect(sectorRows(sectors, i18n.getFixedT('en-US')).map((r) => r.label)).toEqual(['Financial Svcs', 'Shell Companies']);
  });

  it('keeps zero moves, screener fields and negative returns', () => {
    const data = [{ symbol: 'ZZZZ', company_name: 'Example', market_cap: 750, exchange_short_name: 'NYSE', last_annual_dividend: 1, change_fraction: 0 }];
    const results = [{ symbol: 'ZZZZ', companyName: 'Example', marketCap: 750, exchangeShortName: 'NYSE', lastAnnualDividend: 1, change: 0 }];
    expect(readScreener({ data })).toEqual(readScreener({ results }));
    expect(readMarketMovers({ data: [{ symbol: 'ZZZZ', change_fraction: -0.025 }] })).toEqual(
      readMarketMovers({ results: [{ symbol: 'ZZZZ', change_percent: -2.5 }] }),
    );
  });
});

describe.each(['options_chain', 'market_movers'])('%s detail panel', (type) => {
  it('opens for current and saved rows and falls back to text for empty answers', () => {
    const rows = [{ symbol: 'AAPL' }];
    const panel = artifactPanel({ type, data: rows });
    expect(panel).not.toBeNull();
    expect(artifactPanel({ type, results: rows })).toBe(panel);
    expect(artifactPanel({ type, data: [] })).toBeNull();
    expect(artifactPanel({ type, error: 'not_found' })).toBeNull();
  });
});
