import { describe, it, expect } from 'vitest';
import i18n from '@/i18n';
import {
  isPriceTriggerConfig,
  formatPriceTrigger,
  formatQuoted,
  formatRetriggerMode,
  listedIn,
  meterReading,
  normalizeSymbol,
} from '../price';
import type { PriceTriggerConfig } from '../types';

const en = i18n.getFixedT('en-US');

const validConfig: PriceTriggerConfig = {
  symbol: 'AAPL',
  conditions: [{ type: 'price_above', value: 200 }],
  retrigger: { mode: 'one_shot' },
};

/* --------------------------------------------------------- */
/*  isPriceTriggerConfig                                      */
/* --------------------------------------------------------- */
describe('isPriceTriggerConfig', () => {
  it('returns true for a valid config', () => {
    expect(isPriceTriggerConfig(validConfig)).toBe(true);
  });

  it('returns true when optional fields are present', () => {
    const cfg = {
      ...validConfig,
      market: 'stock',
      retrigger: { mode: 'recurring', cooldown_seconds: 3600 },
    };
    expect(isPriceTriggerConfig(cfg)).toBe(true);
  });

  it('returns false for null', () => {
    expect(isPriceTriggerConfig(null)).toBe(false);
  });

  it('returns false for undefined', () => {
    expect(isPriceTriggerConfig(undefined)).toBe(false);
  });

  it('returns false for a string', () => {
    expect(isPriceTriggerConfig('AAPL')).toBe(false);
  });

  it('returns false for a number', () => {
    expect(isPriceTriggerConfig(42)).toBe(false);
  });

  it('returns false when symbol is missing', () => {
    expect(
      isPriceTriggerConfig({ conditions: [], retrigger: { mode: 'one_shot' } }),
    ).toBe(false);
  });

  it('returns false when symbol is not a string', () => {
    expect(
      isPriceTriggerConfig({ symbol: 123, conditions: [], retrigger: { mode: 'one_shot' } }),
    ).toBe(false);
  });

  it('returns false when conditions is missing', () => {
    expect(
      isPriceTriggerConfig({ symbol: 'AAPL', retrigger: { mode: 'one_shot' } }),
    ).toBe(false);
  });

  it('returns false when conditions is not an array', () => {
    expect(
      isPriceTriggerConfig({ symbol: 'AAPL', conditions: 'bad', retrigger: { mode: 'one_shot' } }),
    ).toBe(false);
  });

  it('returns false for an empty object', () => {
    expect(isPriceTriggerConfig({})).toBe(false);
  });
});

/* --------------------------------------------------------- */
/*  formatPriceTrigger                                        */
/* --------------------------------------------------------- */
describe('formatPriceTrigger', () => {
  it('returns fallback for null', () => {
    expect(formatPriceTrigger(null, en, 'en-US')).toBe('Price alert');
  });

  it('returns fallback for undefined', () => {
    expect(formatPriceTrigger(undefined, en, 'en-US')).toBe('Price alert');
  });

  it('returns fallback for a malformed object', () => {
    expect(formatPriceTrigger({ foo: 'bar' } as any, en, 'en-US')).toBe('Price alert');
  });

  it('returns symbol alert when conditions array is empty', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'TSLA',
      conditions: [],
      retrigger: { mode: 'one_shot' },
    };
    expect(formatPriceTrigger(cfg, en, 'en-US')).toBe('TSLA price alert');
  });

  it('formats price_above condition', () => {
    expect(formatPriceTrigger(validConfig, en, 'en-US')).toBe('AAPL > $200.00');
  });

  it('formats price_below condition', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'GOOG',
      conditions: [{ type: 'price_below', value: 150.5 }],
      retrigger: { mode: 'one_shot' },
    };
    expect(formatPriceTrigger(cfg, en, 'en-US')).toBe('GOOG < $150.50');
  });

  it('formats pct_change_above with day_open reference', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'MSFT',
      conditions: [{ type: 'pct_change_above', value: 5, reference: 'day_open' }],
      retrigger: { mode: 'one_shot' },
    };
    expect(formatPriceTrigger(cfg, en, 'en-US')).toContain('MSFT');
    expect(formatPriceTrigger(cfg, en, 'en-US')).toContain('5.00%');
    expect(formatPriceTrigger(cfg, en, 'en-US')).toContain('open');
  });

  it('formats pct_change_below with previous_close reference', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'AMZN',
      conditions: [{ type: 'pct_change_below', value: 3, reference: 'previous_close' }],
      retrigger: { mode: 'one_shot' },
    };
    expect(formatPriceTrigger(cfg, en, 'en-US')).toContain('AMZN');
    expect(formatPriceTrigger(cfg, en, 'en-US')).toContain('3.00%');
    expect(formatPriceTrigger(cfg, en, 'en-US')).toContain('close');
  });

  it('uses only the first condition', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'NVDA',
      conditions: [
        { type: 'price_above', value: 100 },
        { type: 'price_below', value: 50 },
      ],
      retrigger: { mode: 'one_shot' },
    };
    expect(formatPriceTrigger(cfg, en, 'en-US')).toBe('NVDA > $100.00');
  });
});

/* --------------------------------------------------------- */
/*  The currency a level is in                                */
/* --------------------------------------------------------- */
describe('the currency of a price alert', () => {
  const above = (symbol: string, value: number, market?: PriceTriggerConfig['market']): PriceTriggerConfig => ({
    symbol,
    ...(market ? { market } : {}),
    conditions: [{ type: 'price_above', value }],
    retrigger: { mode: 'one_shot' },
  });

  it.each([
    ['000001.SZ', 15, '000001.SZ > CN¥15.00', '000001.SZ > ¥15.00'],
    ['0700.HK', 450, '0700.HK > HK$450.00', '0700.HK > HK$450.00'],
    ['AAPL', 1200, 'AAPL > $1,200.00', 'AAPL > US$1,200.00'],
    // An index is points, and a venue nothing names a currency for stays bare.
    ['SPX', 8000, 'SPX > 8,000.00', 'SPX > 8,000.00'],
    ['PETR4.SA', 41, 'PETR4.SA > 41.00', 'PETR4.SA > 41.00'],
    // Every digit the level was set with.
    ['8193.HK', 0.385, '8193.HK > HK$0.385', '8193.HK > HK$0.385'],
  ])('is the listing\'s own for %s', (symbol, value, inEnglish, inChinese) => {
    expect(formatPriceTrigger(above(symbol, value), en, 'en-US')).toBe(inEnglish);
    expect(formatPriceTrigger(above(symbol, value), i18n.getFixedT('zh-CN'), 'zh-CN')).toBe(inChinese);
  });

  it('is none for a symbol the alert watches as an index', () => {
    expect(listedIn(above('HSI', 1, 'index')).currency).toBeNull();
    expect(listedIn(above('HSI', 1)).currency).toBe('USD');
  });

  it('is the same off the ticker as off the quote for a counter priced apart from its venue', () => {
    for (const [symbol, currency] of [['9803.HK', 'USD'], ['80700.HK', 'CNY'], ['900901.SH', 'USD'], ['200002.SZ', 'HKD']]) {
      expect(listedIn(above(symbol, 1)).currency, symbol).toBe(currency);
      expect(listedIn(above(symbol, 1), { price: 1, currency }).currency, symbol).toBe(currency);
    }
  });

  it.each([
    [1.004, 1.003, '$1.004'],
    [1.005, 1.01, '$1.005'],
    [1.288, 1.35, '$1.29'],
    [1.35, 1.35, '$1.35'],
  ])('keeps a quote of %s on its own side of a level of %s', (price, level, printed) => {
    const reading = meterReading(above('AAPL', level), { price });
    if (reading?.unit !== 'price') throw new Error('not a price reading');
    expect(formatQuoted(reading.current, reading.listed, 'en-US')).toBe(printed);
  });

  it('reads a symbol in the spelling the server stores it in', () => {
    expect(normalizeSymbol('\uFF10\uFF17\uFF10\uFF10\uFF0E\uFF28\uFF2B')).toBe('0700.HK');
    expect(normalizeSymbol(' 700.hk ')).toBe('0700.HK');
    expect(normalizeSymbol('^gspc')).toBe('GSPC');
  });

  it('gives the meter the currency and the digits a low price is quoted to', () => {
    const reading = meterReading(above('8193.HK', 0.385), { price: 0.108, currency: 'HKD', asset_class: 'equity' });
    expect(reading).toMatchObject({ unit: 'price', listed: { currency: 'HKD' } });
    if (reading?.unit !== 'price') throw new Error('not a price reading');
    expect(formatQuoted(reading.current, reading.listed, 'en-US')).toBe('HK$0.108');
  });
});

/* --------------------------------------------------------- */
/*  formatRetriggerMode                                       */
/* --------------------------------------------------------- */
describe('formatRetriggerMode', () => {
  it('returns One-shot for null', () => {
    expect(formatRetriggerMode(null, en)).toBe('One-shot');
  });

  it('returns One-shot for undefined', () => {
    expect(formatRetriggerMode(undefined, en)).toBe('One-shot');
  });

  it('returns One-shot for a malformed object', () => {
    expect(formatRetriggerMode({ bad: true } as any, en)).toBe('One-shot');
  });

  it('returns One-shot for one_shot mode', () => {
    expect(formatRetriggerMode(validConfig, en)).toBe('One-shot');
  });

  it('returns Recurring with hours when cooldown_seconds is set', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'AAPL',
      conditions: [{ type: 'price_above', value: 200 }],
      retrigger: { mode: 'recurring', cooldown_seconds: 7200 },
    };
    expect(formatRetriggerMode(cfg, en)).toBe('Recurring (2h)');
  });

  it('returns Recurring when cooldown rounds to zero hours', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'AAPL',
      conditions: [{ type: 'price_above', value: 200 }],
      retrigger: { mode: 'recurring', cooldown_seconds: 60 },
    };
    expect(formatRetriggerMode(cfg, en)).toBe('Recurring');
  });

  it('returns Recurring (daily) when no cooldown_seconds', () => {
    const cfg: PriceTriggerConfig = {
      symbol: 'AAPL',
      conditions: [{ type: 'price_above', value: 200 }],
      retrigger: { mode: 'recurring' },
    };
    expect(formatRetriggerMode(cfg, en)).toBe('Recurring (daily)');
  });

  it('returns One-shot when retrigger is missing entirely', () => {
    // Simulate an object that passes the guard but has no retrigger
    // (retrigger is required in the type but might be absent at runtime)
    const cfg = { symbol: 'AAPL', conditions: [] } as any;
    expect(formatRetriggerMode(cfg, en)).toBe('One-shot');
  });
});

describe('price text in Chinese', () => {
  const zh = i18n.getFixedT('zh-CN');

  it('reads in the reader\'s language', () => {
    const move: PriceTriggerConfig = {
      symbol: 'SPX',
      conditions: [{ type: 'pct_change_above', value: 1.5, reference: 'previous_close' }],
      retrigger: { mode: 'recurring', cooldown_seconds: 14400 },
    };
    expect(formatPriceTrigger(move, zh, 'zh-CN')).toBe('SPX 较昨收 ↑1.50%');
    expect(formatRetriggerMode(move, zh)).toBe('循环（每 4 小时）');
    expect(formatRetriggerMode(validConfig, zh)).toBe('单次触发');
  });
});
