// @vitest-environment node
/**
 * The one reading of a company-overview quote block that the chat cards and
 * the MarketView panel share. Neutral placeholder symbols and fabricated
 * numbers only; the index codes are public benchmark spellings.
 */
import { describe, it, expect, vi } from 'vitest';
import { deriveOverviewQuote } from '../overview';

// A block read at 22:30 New York on a Monday night, its last trade at 22:10.
const TONIGHT = {
  lastTradeAt: Date.parse('2026-12-14T22:10:00-05:00'),
  asOfTs: Date.parse('2026-12-14T22:30:00-05:00'),
};

describe('deriveOverviewQuote', () => {
  it('reads a snapshot-shaped quote by its regular session, not the blended price', () => {
    const q = deriveOverviewQuote(
      {
        name: 'Acme Corp',
        currency: 'USD',
        quote: {
          price: 101.25, change: 3.25, changePct: 3.32,
          regularClose: 100, regularChange: 2, regularChangePct: 2.04,
          marketStatus: 'open',
        },
      },
      'ACME',
    );
    expect(q).toMatchObject({
      displayPrice: 100, displayChange: 2, displayChangePct: 2.04,
      currency: 'USD', statementCurrency: 'USD', isIndex: false,
      isExtended: false, hasExtPrice: false,
    });
  });

  it('overnight, leads a rolled row with the previous close and splits the night print off it', () => {
    // After the roll the snapshot is the coming trade date's: its price (which
    // the producer also sends as regularClose) is the night's print, and its
    // own change the night's move, not the day's.
    const q = deriveOverviewQuote(
      {
        name: 'Acme Corp',
        currency: 'USD',
        quote: { price: 101.5, regularClose: 101.5, change: 1.5, changePct: 1.5, previousClose: 100, lastTradePrice: 101.5, ...TONIGHT, marketStatus: 'overnight_trading' },
      },
      'ACME',
    );
    expect(q).toMatchObject({
      displayPrice: 100, displayChange: null, displayChangePct: null,
      isExtended: true, hasExtPrice: true, extPrice: 101.5, extDiff: 1.5,
    });
    expect(q.extDiffPct).toBeCloseTo(1.5);
  });

  it('overnight, leads an unrolled row with its regular close and the day\'s move', () => {
    // Still the day that just traded: the previous close is the one before it.
    const q = deriveOverviewQuote(
      {
        name: 'Acme Corp',
        currency: 'USD',
        quote: {
          price: 106, regularClose: 105, regularChange: 5, regularChangePct: 5, change: 5, changePct: 5,
          previousClose: 100, lastTradePrice: 106, ...TONIGHT, marketStatus: 'overnight_trading',
        },
      },
      'ACME',
    );
    expect(q).toMatchObject({
      displayPrice: 105, displayChange: 5, displayChangePct: 5,
      isExtended: true, hasExtPrice: true, extPrice: 106, extDiff: 1,
    });
    expect(q.extDiffPct).toBeCloseTo(100 / 105, 6);
  });

  it('overnight, an after-hours last trade is not the night\'s print', () => {
    // Nothing traded tonight: the last trade is the evening's, 106 off a 105 close.
    const quiet = {
      price: 106, regularClose: 105, regularChange: 5, regularChangePct: 5, change: 6, changePct: 6,
      previousClose: 100, lastTradePrice: 106, lastTradeAt: Date.parse('2026-12-14T19:30:00-05:00'),
      asOfTs: TONIGHT.asOfTs, marketStatus: 'overnight_trading',
    };
    expect(deriveOverviewQuote({ name: 'Acme Corp', currency: 'USD', quote: quiet }, 'ACME')).toMatchObject({
      displayPrice: 105, displayChange: 5, hasExtPrice: false, extDiff: 0,
    });
    // A block with no trade time at all gives no evidence either.
    const { lastTradeAt: _at, ...untimed } = quiet;
    expect(deriveOverviewQuote({ name: 'Acme Corp', currency: 'USD', quote: untimed }, 'ACME').hasExtPrice).toBe(false);
    // The night's own move stands without a trade timed tonight, measured off the close.
    const moved = deriveOverviewQuote(
      { name: 'Acme Corp', currency: 'USD', quote: { ...quiet, overnightTradingChange: -1.05, overnightTradingChangePct: -1 } },
      'ACME',
    );
    expect(moved).toMatchObject({ displayPrice: 105, hasExtPrice: true, extPrice: 103.95, extDiff: -1.05, extDiffPct: -1 });
  });

  it('reads a saved overnight block the same on a later day', () => {
    const quote = {
      price: 106, regularClose: 105, regularChange: 5, regularChangePct: 5, previousClose: 100,
      lastTradePrice: 106, ...TONIGHT, marketStatus: 'overnight_trading',
    };
    vi.useFakeTimers();
    try {
      vi.setSystemTime(new Date('2026-12-16T12:00:00-05:00'));
      expect(deriveOverviewQuote({ name: 'Acme Corp', currency: 'USD', quote }, 'ACME')).toMatchObject({
        hasExtPrice: true, extPrice: 106, extDiff: 1,
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it('before the open, leads a rolled row with the previous close and splits the early move off it', () => {
    const q = deriveOverviewQuote(
      { quote: { price: 101, regularClose: 101, change: 1, changePct: 1, previousClose: 100, lastTradePrice: 101, earlyTradingChangePct: 1, marketStatus: 'early_trading' } },
      'ACME',
    );
    expect(q).toMatchObject({ displayPrice: 100, displayChange: null, displayChangePct: null, hasExtPrice: true, extPrice: 101, extDiff: 1 });
  });

  it('before the open, names a pre-market trade with no early percent off the previous close', () => {
    // The agent's text of this block reads "Pre-Market Price: 1939.86 (-10.14 from close)".
    const quote = {
      price: 1939.86, regularClose: null, previousClose: 1950, lastTradePrice: 1939.86,
      lastTradeAt: Date.parse('2026-11-06T04:04:20-05:00'), asOfTs: Date.parse('2026-11-06T04:30:00-05:00'),
      marketStatus: 'early_trading',
    };
    const q = deriveOverviewQuote({ quote }, 'ACME');
    expect(q).toMatchObject({ displayPrice: 1950, hasExtPrice: true, extPrice: 1939.86 });
    expect(q.extDiff).toBeCloseTo(-10.14, 6);
    // Yesterday evening's trade is not this morning's pre-market print.
    const evening = { ...quote, lastTradeAt: Date.parse('2026-11-05T19:30:00-05:00') };
    expect(deriveOverviewQuote({ quote: evening }, 'ACME')).toMatchObject({ displayPrice: 1950, hasExtPrice: false });
  });

  it('before the open, leads an unrolled row with its regular close and the day\'s move, adding no move of its own', () => {
    // Not rolled yet: previous close is two sessions back, and the last trade is the regular close.
    const q = deriveOverviewQuote(
      { quote: { price: 105, regularClose: 105, regularChange: 5, regularChangePct: 5, previousClose: 100, lastTradePrice: 105, marketStatus: 'early_trading' } },
      'ACME',
    );
    expect(q).toMatchObject({ displayPrice: 105, displayChange: 5, displayChangePct: 5, isExtended: true, hasExtPrice: false, extDiff: 0 });
  });

  it('falls back to the quote\'s own change for a close with nothing to measure it against', () => {
    const q = deriveOverviewQuote(
      { quote: { regularClose: 105, change: 5, changePct: 5, lastTradePrice: 106, lateTradingChangePct: 0.95, marketStatus: 'late_trading' } },
      'ACME',
    );
    expect(q).toMatchObject({ displayPrice: 105, displayChange: 5, displayChangePct: 5, hasExtPrice: true, extDiff: 1 });
  });

  it('reads a provider-shaped quote, with the venue currency and the reported one apart', () => {
    const q = deriveOverviewQuote(
      { name: 'Acme Holdings', reportedCurrency: 'CNY', quote: { price: 436.6, change: -3.4, changePct: -0.77 } },
      'ACME.HK',
    );
    expect(q).toMatchObject({
      displayPrice: 436.6, displayChange: -3.4, displayChangePct: -0.77,
      // No `currency` on the payload: the suffix decides, never a default USD.
      currency: 'HKD', statementCurrency: 'CNY', isIndex: false,
    });
  });

  it('prints earnings in the trading currency, apart from the statements', () => {
    // An ADR's EPS is consensus per ADS, in dollars, though it reports in TWD.
    const q = deriveOverviewQuote({ name: 'Taiwan Semi', currency: 'USD', reportedCurrency: 'TWD' }, 'TSM');
    expect(q).toMatchObject({ statementCurrency: 'TWD', earningsCurrency: 'USD' });
  });

  it('prints an index level with no currency while its statements would still be money', () => {
    const family = deriveOverviewQuote(
      { name: 'S&P 500', currency: 'USD', assetClass: 'index', quote: { price: 5812.34, change: 12.3, changePct: 0.21 } },
      '^GSPC',
    );
    expect(family).toMatchObject({ isIndex: true, currency: null, statementCurrency: 'USD', displayPrice: 5812.34 });

    // A venue-listed index the payload does not label: the CN code range decides.
    const venue = deriveOverviewQuote({ currency: 'CNY', quote: { price: 4439.14 } }, '000300.SH');
    expect(venue).toMatchObject({ isIndex: true, currency: null, statementCurrency: 'CNY' });
  });

  it('splits an extended-hours print off the close only while it differs', () => {
    const late = deriveOverviewQuote(
      { quote: { regularClose: 100, regularChange: 1, lastTradePrice: 102.5, marketStatus: 'late_trading' } },
      'ACME',
    );
    expect(late).toMatchObject({
      marketStatus: 'late_trading', isExtended: true, hasExtPrice: true,
      extPrice: 102.5, extDiff: 2.5, extDiffPct: 2.5,
    });

    const flat = deriveOverviewQuote(
      { quote: { regularClose: 100, lastTradePrice: 100, marketStatus: 'early_trading' } },
      'ACME',
    );
    expect(flat).toMatchObject({ isExtended: true, hasExtPrice: false, extDiff: 0, extDiffPct: 0 });

    // In session the last trade is the price itself, not an extended move.
    const open = deriveOverviewQuote(
      { quote: { regularClose: 100, lastTradePrice: 101, marketStatus: 'open' } },
      'ACME',
    );
    expect(open).toMatchObject({ isExtended: false, hasExtPrice: false });
  });

  it('names a listing local-first and says when nothing names it', () => {
    expect(deriveOverviewQuote({ name: '甲公司', nameEn: 'Acme Holdings' }, 'ACME.HK').dualName).toEqual({
      primary: '甲公司', secondary: 'Acme Holdings', named: true,
    });
    // A name that only repeats the ticker names nothing, so the ticker prints once.
    expect(deriveOverviewQuote({ name: 'ACME' }, 'ACME').dualName).toEqual({
      primary: 'ACME', secondary: null, named: false,
    });
    expect(deriveOverviewQuote({}, 'ACME').dualName.named).toBe(false);
  });

  it('reads a payload with no quote as having no figures', () => {
    expect(deriveOverviewQuote({}, 'ACME')).toMatchObject({
      displayPrice: null, displayChange: null, displayChangePct: null,
      marketStatus: null, extPrice: null, hasExtPrice: false,
    });
  });
});
