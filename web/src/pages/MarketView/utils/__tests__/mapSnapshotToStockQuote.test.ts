import { describe, it, expect } from 'vitest';
import { mapSnapshotToStockQuote } from '../api';

describe('mapSnapshotToStockQuote precision', () => {
  it('keeps a CN fund at its 3-decimal tick', () => {
    const { realTimePrice } = mapSnapshotToStockQuote('510300.SH', {
      symbol: '510300.SH', price: 3.912, open: 3.9, high: 3.925, low: 3.891,
      previous_close: 3.898, change: 0.014, asset_class: 'fund', currency: 'CNY',
    });
    expect(realTimePrice).toMatchObject({
      price: 3.912, high: 3.925, low: 3.891, previousClose: 3.898, change: 0.014,
    });
  });

  it('keeps a sub-dollar stock at the places it was quoted, not cents', () => {
    const { realTimePrice } = mapSnapshotToStockQuote('XXII', {
      symbol: 'XXII', price: 0.0483, previous_close: 0.0741, change: -0.0258, asset_class: 'equity', currency: 'USD',
    });
    expect(realTimePrice).toMatchObject({ price: 0.0483, previousClose: 0.0741, change: -0.0258 });
  });
});

describe('mapSnapshotToStockQuote on a row rolled to the coming trade date', () => {
  // Overnight, pre-market and the closed hour before them: the row has no
  // price of its own until its regular session trades.
  const rolled = { symbol: 'ACME', price: null, previous_close: 1000, market_status: 'overnight_trading', asset_class: 'equity', currency: 'USD' };

  it('holds the previous close as its price, with the extended session\'s change', () => {
    const { realTimePrice, snapshot, stockInfo } = mapSnapshotToStockQuote('ACME', { ...rolled, change: 2.5, change_percent: 0.25, overnight_trading_change: 2.5, overnight_trading_change_percent: 0.25 });
    expect(snapshot).not.toBeNull();
    expect(stockInfo.Price).toBe(1000);
    expect(realTimePrice).toMatchObject({ price: 1000, previousClose: 1000, change: 2.5, changePercent: 0.25 });
    // No regular session yet: no open, high or low rather than zeros.
    expect(realTimePrice).toMatchObject({ open: null, high: null, low: null });
  });

  it('states no move for a name that has not traded since', () => {
    const { realTimePrice } = mapSnapshotToStockQuote('ACME', rolled);
    expect(realTimePrice).toMatchObject({ price: 1000, change: null, changePercent: null });
  });

  it('still falls back when the row has neither price nor previous close', () => {
    const { realTimePrice, snapshot } = mapSnapshotToStockQuote('ACME', { ...rolled, previous_close: null });
    expect(realTimePrice).toBeNull();
    expect(snapshot).toBeNull();
  });
});
