import { afterEach, describe, it, expect, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import i18n from '@/i18n';

vi.mock('@/packs/finance/chat/CompanyCharts', () => {
  const Stub = () => null;
  return {
    PerformanceBarChart: Stub,
    AnalystRatingsChart: Stub,
    QuarterlyRevenueChart: Stub,
    MarginsChart: Stub,
    EarningsSurpriseChart: Stub,
    CashFlowChart: Stub,
    RevenueBreakdownChart: Stub,
  };
});

import { deriveStockQuote } from '../../hooks/useStockQuoteModel';
import { mapSnapshotToStockQuote } from '../../utils/api';
import type { SnapshotData } from '@/types/market';
import CompanyOverviewPanel from '../CompanyOverviewPanel';

/** The header's quote for a snapshot row, or one still waiting for its row. */
const headerQuote = (symbol: string, snapshot: SnapshotData | null = null) => deriveStockQuote({
  symbol, ...mapSnapshotToStockQuote(symbol, snapshot), quoteData: null, marketStatus: null, wsStatus: 'disconnected',
});

const props = { symbol: '000300.SH', onClose: () => {}, loading: false, quote: headerQuote('000300.SH') };

afterEach(async () => {
  await act(() => i18n.changeLanguage('en-US'));
});

describe('CompanyOverviewPanel', () => {
  it('an index prints points bare, the symbol once, and says why fundamentals are absent', () => {
    render(
      <CompanyOverviewPanel
        {...props}
        data={{
          symbol: '000300.SH', currency: 'CNY', assetClass: 'index',
          quote: { price: 4439.14, change: -78.95, changePct: -1.75, yearLow: 4394.29, yearHigh: 5064.27 },
        }}
      />,
    );
    expect(screen.getByText('4,439.14')).toBeInTheDocument();
    expect(screen.getByText('-78.95 (-1.75%)')).toBeInTheDocument();
    expect(screen.getByText('4,394.29 - 5,064.27')).toBeInTheDocument();
    expect(screen.getAllByText('000300.SH')).toHaveLength(1);
    expect(screen.getByText(/apply to companies, not to an index/)).toBeInTheDocument();
  });

  it('prints a pence listing\'s quote at the places it trades in, and its EPS at two', () => {
    render(
      <CompanyOverviewPanel
        {...props}
        symbol="VOD.L"
        data={{
          symbol: 'VOD.L', currency: 'GBP',
          quote: { price: 1.172, change: 0.0035, changePct: 0.3, previousClose: 1.1685, yearLow: 0.85235, yearHigh: 1.32072, eps: 0.0571 },
        }}
      />,
    );
    expect(screen.getByText('£1.172')).toBeInTheDocument();
    expect(screen.getByText('+£0.0035 (+0.30%)')).toBeInTheDocument();
    expect(screen.getByText('£0.8524 - £1.3207')).toBeInTheDocument();
    expect(screen.getByText('£0.06')).toBeInTheDocument();
  });

  it('an index the payload does not label is still read from its code', () => {
    render(<CompanyOverviewPanel {...props} data={{ symbol: '000300.SH', currency: 'CNY', quote: { price: 4439.14 } }} />);
    expect(screen.getByText('4,439.14')).toBeInTheDocument();
    expect(screen.queryAllByText(/¥/)).toHaveLength(0);
  });

  it('a company leads with both names and the ticker, and counts in the reader\'s locale', async () => {
    render(
      <CompanyOverviewPanel
        {...props}
        symbol="ACME.HK"
        data={{
          symbol: 'ACME.HK', name: '甲公司', nameEn: 'Acme Holdings', currency: 'HKD',
          quote: { price: 436.6, change: 3.4, changePct: 0.78, volume: 12_345_678, pe: 21.456 },
        }}
      />,
    );
    expect(screen.getByText('甲公司')).toBeInTheDocument();
    expect(screen.getByText('Acme Holdings')).toBeInTheDocument();
    expect(screen.getByText('ACME.HK')).toBeInTheDocument();
    expect(screen.getByText('HK$436.60')).toBeInTheDocument();
    expect(screen.getByText('+HK$3.40 (+0.78%)')).toBeInTheDocument();
    expect(screen.getByText('12.35M')).toBeInTheDocument();
    expect(screen.getByText('21.46')).toBeInTheDocument();

    await act(() => i18n.changeLanguage('zh-CN'));
    expect(screen.getByText('1234.57万')).toBeInTheDocument();
  });

  it('clips long names to an ellipsis but never the ticker', () => {
    render(
      <CompanyOverviewPanel
        {...props}
        symbol="ACME.HK"
        data={{
          symbol: 'ACME.HK', name: '甲公司', nameEn: 'Acme Holdings International Group Limited', currency: 'HKD',
          quote: { price: 436.6 },
        }}
      />,
    );
    const row = screen.getByText('ACME.HK').parentElement!;
    expect(row.style.minWidth).toBe('0px');
    for (const name of ['甲公司', 'Acme Holdings International Group Limited']) {
      const el = screen.getByText(name);
      expect(el.style.textOverflow).toBe('ellipsis');
      expect(el.style.minWidth).toBe('0px');
      expect(el).toHaveAttribute('title', name);
    }
    expect(screen.getByText('ACME.HK').style.flexShrink).toBe('0');
  });

  it('a company payload with nothing to draw reads as no data', () => {
    render(<CompanyOverviewPanel {...props} symbol="ACME" data={{ symbol: 'ACME' }} />);
    expect(screen.getByText('No data available')).toBeInTheDocument();
  });

  it('prints the header\'s live quote over the one the overview was cached with, and times the rest', () => {
    const readAt = new Date();
    readAt.setHours(10, 32, 0, 0);
    const { container } = render(
      <CompanyOverviewPanel
        {...props}
        symbol="ACME.HK"
        quote={headerQuote('ACME.HK', {
          symbol: 'ACME.HK', currency: 'HKD', price: 352.4, change: -6.6, change_percent: -1.84,
          previous_close: 359, open: 358, high: 360.2, low: 349.2, volume: 16_912_400,
        })}
        data={{
          symbol: 'ACME.HK', currency: 'HKD', asOfTs: readAt.getTime(),
          quote: {
            price: 351.8, change: -7.2, changePct: -2.01, open: 358, previousClose: 359, dayHigh: 359, dayLow: 349.6,
            volume: 15_698_531, yearHigh: 639, yearLow: 333, marketCap: 3.17e12, pe: 11.53,
          },
        }}
      />,
    );
    expect(screen.getByText('HK$352.40')).toBeInTheDocument();
    expect(screen.getByText('-HK$6.60 (-1.84%)')).toBeInTheDocument();
    expect(screen.getByText('HK$349.20 - HK$360.20')).toBeInTheDocument();
    expect(screen.getByText('16.91M')).toBeInTheDocument();
    expect(screen.queryByText('HK$351.80')).not.toBeInTheDocument();
    // The time stands between the live figures and the overview's own.
    expect(container.textContent).toMatch(/16\.91M.*updated 10:32\sAM.*HK\$333\.00 - HK\$639\.00.*HK\$3\.17T.*11\.53/);
  });

  it('puts the time above the price while the overview\'s own is all there is', () => {
    const { container } = render(
      <CompanyOverviewPanel
        {...props}
        symbol="ACME.HK"
        quote={headerQuote('ACME.HK')}
        data={{ symbol: 'ACME.HK', currency: 'HKD', asOfTs: new Date().setHours(10, 32, 0, 0), quote: { price: 351.8 } }}
      />,
    );
    expect(container.textContent).toMatch(/updated 10:32\sAM.*HK\$351\.80/);
  });

  it('times the overview\'s figures when it came without a quote', () => {
    const data = { symbol: 'ACME.HK', asOfTs: new Date().setHours(10, 32, 0, 0), performance: { '1D': 1.2 } };
    render(<CompanyOverviewPanel {...props} symbol="ACME.HK" quote={headerQuote('ACME.HK')} data={data} />);
    expect(screen.getByText(/updated 10:32/)).toBeInTheDocument();
  });
});
