import React from 'react';
import { describe, expect, it } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import { LegendLead, LegendStats } from '@/pages/MarketView/components/StockLegendStrip';
import StockHeader from '@/pages/MarketView/components/StockHeader';
import { ChartReplayViewContext, describeReplay, type ChartReplayView } from '../chartReplayView';
import { createValueStore } from '@/lib/valueStore';
import { deriveStockQuote } from '@/pages/MarketView/hooks/useStockQuoteModel';
import { quoteAsOf, replayBaseline } from '../replayQuote';

// The live quote the host built: today's figures, a session status and an after-hours print.
const live = deriveStockQuote({
  symbol: 'AAPL',
  stockInfo: { Symbol: 'AAPL', Name: 'Apple Inc.', Price: 337.76, Volume: 145_370_000, '52WeekHigh': 360.83, '52WeekLow': 243.42 } as never,
  realTimePrice: { symbol: 'AAPL', price: 337.76, open: 331.94, high: 338.62, low: 326.33, change: 9.03, changePercent: 2.75, volume: 0, previousClose: 328.73 },
  quoteData: null,
  snapshot: { symbol: 'AAPL', price: 337.76, previous_close: 328.73, currency: 'USD' },
  marketStatus: { market: 'closed', afterHours: false, earlyHours: false, providers: [] } as Record<string, unknown>,
  wsStatus: 'disconnected',
});

const view: ChartReplayView = {
  quote: (q) => quoteAsOf(q, {
    bar: { time: 1588550400, open: 72.29, high: 73.42, low: 71.58, close: 73.29, volume: 133_570_000 },
    prevClose: 72.27,
    high52: 81.96,
    low52: 42.57,
  }),
  status: 'Replay · May 4, 2020',
  at: '2020-05-04',
  shape: '',
  showFuture: false,
};
const store = (v: ChartReplayView | null) => createValueStore(v);

const cell = (key: string) => screen.getByText(key).nextElementSibling?.textContent;

describe('the chart header in a replay', () => {
  it('prints the bar at the playhead against the bar before it', () => {
    render(<ChartReplayViewContext.Provider value={store(view)}><LegendStats quote={live} detail="full" /></ChartReplayViewContext.Provider>);
    expect(cell('O')).toBe('72.29');
    expect(cell('H')).toBe('73.42');
    expect(cell('L')).toBe('71.58');
    expect(cell('C')).toBe('73.29');
    expect(cell('V')).toBe('133.57M');
    expect(cell('Prev')).toBe('72.27');
    expect(cell('52W')).toBe('42.57–81.96');
    expect(cell('Chg')).toBe('+1.41%');
    expect(screen.queryByText('337.76')).not.toBeInTheDocument();
  });

  it('shows the replayed close and change, and the replay in place of the session', () => {
    render(<ChartReplayViewContext.Provider value={store(view)}><LegendLead symbol="AAPL" quote={live} showName /></ChartReplayViewContext.Provider>);
    expect(screen.getByText('73.29')).toBeInTheDocument();
    expect(screen.getByText('+1.02 (+1.41%)')).toBeInTheDocument();
    expect(screen.getByText('Replay · May 4, 2020')).toBeInTheDocument();
    expect(screen.queryByText('Closed')).not.toBeInTheDocument();
    expect(screen.queryByText('337.76')).not.toBeInTheDocument();
  });

  it('leaves the range out where the replay has no year of bars', () => {
    const minute: ChartReplayView = {
      status: 'Replay · May 4, 2020, 10:35',
      at: '2020-05-04 10:35',
      shape: '',
      showFuture: false,
      quote: (q) => quoteAsOf(q, { bar: { time: 1588588500, open: 72.3, high: 72.4, low: 72.2, close: 72.35 }, prevClose: 72.3, high52: null, low52: null }),
    };
    render(<ChartReplayViewContext.Provider value={store(minute)}><LegendStats quote={live} /></ChartReplayViewContext.Provider>);
    expect(cell('52W')).toBe('—');
  });

  it('blanks every figure while the replay has no bar, rather than show the live ones', () => {
    const loading: ChartReplayView = { status: 'Replay', at: null, shape: '', showFuture: false, quote: (q) => quoteAsOf(q, null) };
    render(<ChartReplayViewContext.Provider value={store(loading)}><LegendStats quote={live} detail="full" /></ChartReplayViewContext.Provider>);
    expect(cell('O')).toBe('—');
    expect(cell('C')).toBe('—');
    expect(screen.queryByText('337.76')).not.toBeInTheDocument();
  });

  it('follows the playhead as the store moves, and goes live when it empties', () => {
    const views = store(view);
    render(<ChartReplayViewContext.Provider value={views}><LegendLead symbol="AAPL" quote={live} /></ChartReplayViewContext.Provider>);
    expect(screen.getByText('73.29')).toBeInTheDocument();
    act(() => views.set({ ...view, quote: (q) => quoteAsOf(q, { bar: { time: 1588636800, open: 73, high: 75, low: 72.9, close: 74.39 }, prevClose: 73.29, high52: null, low52: null }) }));
    expect(screen.getByText('74.39')).toBeInTheDocument();
    act(() => views.set(null));
    expect(screen.getByText('337.76')).toBeInTheDocument();
  });

  it('prints the live quote with no replay', () => {
    render(<LegendLead symbol="AAPL" quote={live} />);
    expect(screen.getByText('337.76')).toBeInTheDocument();
    expect(screen.queryByText(/Replay ·/)).not.toBeInTheDocument();
  });
});

describe('the phone header in a replay', () => {
  const header = (value: ChartReplayView | null) => render(
    <ChartReplayViewContext.Provider value={store(value)}>
      <StockHeader symbol="AAPL" quote={live} onToggleOverview={() => {}} wsStatus="disconnected" />
    </ChartReplayViewContext.Provider>,
  );

  it('shows the quote at the playhead and the replay in place of the session', () => {
    header(view);
    expect(screen.getAllByText('73.29').length).toBeGreaterThan(0);
    expect(screen.getByText('Replay · May 4, 2020')).toBeInTheDocument();
    expect(screen.queryByText('337.76')).not.toBeInTheDocument();
    expect(screen.queryByText('328.73')).not.toBeInTheDocument();
  });

  it('shows the live quote with no replay', () => {
    header(null);
    expect(screen.getAllByText('337.76').length).toBeGreaterThan(0);
    expect(screen.queryByText(/Replay ·/)).not.toBeInTheDocument();
  });
});

describe('a capture of a chart in replay', () => {
  it('says the bars after the playhead are hidden, with the quote as of that bar', () => {
    const lines = describeReplay(view, live)!;
    expect(lines[0]).toBe('Bar replay: the chart stops at 2020-05-04; the bars after it are hidden, and the figures here are as of that bar.');
    expect(lines).toContain('Price at that bar: $73.29 (+$1.02 / 1.41%)');
    expect(lines.join('\n')).not.toContain('337.76');
  });

  it('says they show greyed when Show future is on', () => {
    const [first] = describeReplay({ ...view, showFuture: true }, live)!;
    expect(first).toBe('Bar replay: the chart stops at 2020-05-04; the bars after it are drawn greyed out (Show future is on), and the figures here are as of that bar.');
  });

  it('describes nothing while the chart is live', () => {
    expect(describeReplay(null, live)).toBeNull();
  });
});

describe('a baseline chart in replay', () => {
  it('measures from the close before the playhead\'s session, not the live quote\'s, years and hundreds of dollars away', () => {
    const at = { bar: { time: 1588550400, open: 72.29, high: 73.42, low: 71.58, close: 73.29 }, prevClose: 72.27, high52: null, low52: null };
    expect(live.previousClose).toBe(328.73);
    expect(replayBaseline(at, 71)).toBe(72.27);
    // The first session has none before it: its first open, for every bar of it.
    expect(replayBaseline({ ...at, prevClose: null }, 71)).toBe(71);
    expect(replayBaseline(null, 71)).toBeNull();
  });
});
