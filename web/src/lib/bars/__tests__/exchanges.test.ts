// @vitest-environment node
import { readFileSync } from 'node:fs';
import { describe, it, expect } from 'vitest';
import commodityCodes from '../../__tests__/__fixtures__/commodity_codes.json';
import { quotePlaces } from '../currencyDisplay';
import {
  CODE_CURRENCY,
  COMMODITY_CODES,
  FOREIGN_EXCHANGES,
  US_MARKET_TZ,
  currencyForSymbol,
  displaySpelling,
  isIndexFamilySpelling,
  isIndexListing,
  isUSEquity,
  minorUnitPlacesForSymbol,
  quoteCurrency,
  regularHoursForSymbol,
  timezoneForSymbol,
  venueLabelForSymbol,
} from '../exchanges';

describe('exchange suffix table', () => {
  it('resolves listing currency for every mapped suffix', () => {
    expect(currencyForSymbol('VOD.L')).toBe('GBP');
    expect(currencyForSymbol('0700.HK')).toBe('HKD');
    expect(currencyForSymbol('7203.T')).toBe('JPY');
    expect(currencyForSymbol('SHOP.TO')).toBe('CAD');
    expect(currencyForSymbol('MC.PA')).toBe('EUR');
    expect(currencyForSymbol('SAP.DE')).toBe('EUR');
    expect(currencyForSymbol('ASML.AS')).toBe('EUR');
    expect(currencyForSymbol('SAN.MC')).toBe('EUR');
    expect(currencyForSymbol('600519.SS')).toBe('CNY');
    expect(currencyForSymbol('600519.SH')).toBe('CNY');
    expect(currencyForSymbol('000001.SZ')).toBe('CNY');
    expect(currencyForSymbol('430047.BJ')).toBe('CNY');
    expect(currencyForSymbol('BHP.AX')).toBe('AUD');
  });

  it('prices HKEX RMB counters in renminbi and GEM codes in HKD', () => {
    expect(currencyForSymbol('80700.HK')).toBe('CNY');
    expect(currencyForSymbol('89988.hk')).toBe('CNY');
    expect(currencyForSymbol('080700.HK')).toBe('CNY');
    expect(currencyForSymbol('8083.HK')).toBe('HKD');
    expect(currencyForSymbol('08083.HK')).toBe('HKD');
    expect(currencyForSymbol('8000.HK')).toBe('HKD');
    expect(currencyForSymbol('800000.HK')).toBe('HKD');
    expect(currencyForSymbol('90000.HK')).toBe('HKD');
    expect(timezoneForSymbol('80700.HK')).toBe('Asia/Hong_Kong');
  });

  it('holds the code ranges the server does, and only those', () => {
    // Held to the server's registry by tests/unit/test_code_currency_contract.py.
    const contract = readFileSync(new URL('../../__tests__/__fixtures__/code_currency.json', import.meta.url), 'utf8');
    expect(CODE_CURRENCY).toEqual(JSON.parse(contract));
  });

  it('prices HKEX dollar counters and B-shares in the currency they trade in', () => {
    for (const symbol of ['9000.HK', '9599.HK', '09074.HK', '900901.SH', '900901.SS']) {
      expect(currencyForSymbol(symbol), symbol).toBe('USD');
    }
    for (const symbol of ['8999.HK', '9600.HK', '9988.HK', '200002.SZ']) {
      expect(currencyForSymbol(symbol), symbol).toBe('HKD');
    }
    expect(currencyForSymbol('900901.SZ')).toBe('CNY');
    expect(currencyForSymbol('600519.SH')).toBe('CNY');
  });

  it('defaults unmapped / US symbols to USD', () => {
    expect(currencyForSymbol('AAPL')).toBe('USD');
    expect(currencyForSymbol('BRK.B')).toBe('USD'); // dot, but "B" is not an exchange
    expect(currencyForSymbol('')).toBe('USD');
    expect(currencyForSymbol(null)).toBe('USD');
  });

  it('names no currency for a suffix no venue here knows', () => {
    expect(currencyForSymbol('PETR4.SA')).toBeNull();
    expect(currencyForSymbol('petr4.sa')).toBeNull();
    expect(quoteCurrency(null, 'PETR4.SA')).toBeNull();
    expect(quoteCurrency('BRL', 'PETR4.SA')).toBe('BRL');
    expect(currencyForSymbol('BRK-B')).toBe('USD');
    expect(currencyForSymbol('GC=F')).toBe('USD');
    expect(currencyForSymbol('SPY.US')).toBe('USD');
    expect(currencyForSymbol('BRK.B.US')).toBe('USD');
  });

  it('classifies foreign listings as non-US (and US/indexes correctly)', () => {
    expect(isUSEquity('AAPL')).toBe(true);
    expect(isUSEquity('BRK.B')).toBe(true); // unknown suffix → US
    expect(isUSEquity('^GSPC')).toBe(false); // index
    expect(isUSEquity('VOD.L')).toBe(false);
    expect(isUSEquity('600519.SS')).toBe(false);
    expect(isUSEquity('600519.SH')).toBe(false); // .SH/.BJ are accepted inbound spellings
    expect(isUSEquity('430047.BJ')).toBe(false);
    expect(isUSEquity(null)).toBe(true);
  });

  it('fixes ASML.AS both ways — EUR currency AND non-US (was USD + US)', () => {
    expect(currencyForSymbol('ASML.AS')).toBe('EUR');
    expect(isUSEquity('ASML.AS')).toBe(false);
  });

  it('FOREIGN_EXCHANGES is derived from the table (union of both old lists)', () => {
    for (const suffix of ['HK', 'SS', 'SH', 'SZ', 'BJ', 'L', 'T', 'TO', 'AX', 'DE', 'PA', 'MC', 'AS']) {
      expect(FOREIGN_EXCHANGES.has(suffix)).toBe(true);
    }
  });

  it('resolves the venue timezone for mapped suffixes', () => {
    expect(timezoneForSymbol('VOD.L')).toBe('Europe/London');
    expect(timezoneForSymbol('0700.HK')).toBe('Asia/Hong_Kong');
    expect(timezoneForSymbol('7203.T')).toBe('Asia/Tokyo');
    expect(timezoneForSymbol('SHOP.TO')).toBe('America/Toronto');
    expect(timezoneForSymbol('600519.SS')).toBe('Asia/Shanghai');
    expect(timezoneForSymbol('600519.SH')).toBe('Asia/Shanghai');
    expect(timezoneForSymbol('430047.BJ')).toBe('Asia/Shanghai');
    expect(timezoneForSymbol('BHP.AX')).toBe('Australia/Sydney');
    expect(timezoneForSymbol('005930.KS')).toBe('Asia/Seoul');
  });

  it('defaults US / index / unknown symbols to ET', () => {
    expect(timezoneForSymbol('AAPL')).toBe(US_MARKET_TZ);
    expect(timezoneForSymbol('BRK.B')).toBe(US_MARKET_TZ); // dot, but "B" is not an exchange
    expect(timezoneForSymbol('^GSPC')).toBe(US_MARKET_TZ);
    expect(timezoneForSymbol(null)).toBe(US_MARKET_TZ);
  });

  it('gives caret-spelled foreign index families their home venue', () => {
    expect(timezoneForSymbol('^HSI')).toBe('Asia/Hong_Kong');
    expect(currencyForSymbol('^HSI')).toBe('HKD');
    expect(timezoneForSymbol('^HSTECH')).toBe('Asia/Hong_Kong');
    expect(currencyForSymbol('^HSTECH')).toBe('HKD');
    expect(timezoneForSymbol('^N225')).toBe('Asia/Tokyo');
    expect(currencyForSymbol('^FTSE')).toBe('GBP');
    expect(timezoneForSymbol('^GDAXI')).toBe('Europe/Berlin');
    expect(timezoneForSymbol('^TWII')).toBe('Asia/Taipei');
    expect(currencyForSymbol('^NSEI')).toBe('INR');
    expect(timezoneForSymbol('^AXJO')).toBe('Australia/Sydney');
    expect(isUSEquity('^HSI')).toBe(false);
    // Unknown families stay on the US default.
    expect(timezoneForSymbol('^XYZ')).toBe(US_MARKET_TZ);
    expect(currencyForSymbol('^XYZ')).toBe('USD');
  });

  it('classifies the backend-mirrored suffixes added with tz support as foreign', () => {
    for (const sym of ['005930.KS', '035720.KQ', '2330.TW', 'D05.SI', 'RELIANCE.NS', 'ENI.MI', 'NESN.SW']) {
      expect(isUSEquity(sym)).toBe(false);
    }
    expect(currencyForSymbol('005930.KS')).toBe('KRW');
    expect(currencyForSymbol('2330.TW')).toBe('TWD');
    expect(currencyForSymbol('NESN.SW')).toBe('CHF');
  });
});

describe('regularHoursForSymbol', () => {
  it("reads a venue's hours, a lunch break as two spans", () => {
    expect(regularHoursForSymbol('7203.T')).toEqual([[540, 690], [750, 930]]);
    expect(regularHoursForSymbol('0700.HK')).toEqual([[570, 720], [780, 960]]);
    expect(regularHoursForSymbol('^HSI')).toEqual(regularHoursForSymbol('0700.HK'));
  });

  it('falls back to US hours where the timezone falls back to ET', () => {
    for (const symbol of ['AAPL', 'BRK.B', '^GSPC', 'PETR4.SA', null]) {
      expect(regularHoursForSymbol(symbol)).toEqual([[570, 960]]);
    }
  });

  it('is null for a listed venue with no hours here', () => {
    expect(regularHoursForSymbol('NESN.SW')).toBeNull();
  });
});

describe('venueLabelForSymbol', () => {
  it('names the venue of a foreign listing and nothing else', () => {
    expect(venueLabelForSymbol('0700.HK')).toBe('HK');
    expect(venueLabelForSymbol('600519.SS')).toBe('SH');
    expect(venueLabelForSymbol('VOD.L')).toBe('LON');
    expect(venueLabelForSymbol('AMD')).toBeNull();
    expect(venueLabelForSymbol('^HSI')).toBeNull();
    expect(venueLabelForSymbol('BRK.B')).toBeNull();
  });
});

describe('displaySpelling', () => {
  it('spells Shanghai .SH and leaves every other symbol trimmed and uppercased', () => {
    expect(displaySpelling('600519.ss')).toBe('600519.SH');
    expect(displaySpelling(' 600519.SH ')).toBe('600519.SH');
    expect(displaySpelling('000001.sz')).toBe('000001.SZ');
    expect(displaySpelling('aapl')).toBe('AAPL');
    expect(displaySpelling('^gspc')).toBe('^GSPC');
  });

  it('spells a US class share dashed, as the server stores it', () => {
    expect(displaySpelling('brk.b')).toBe('BRK-B');
    expect(displaySpelling('BF-B')).toBe('BF-B');
    expect(displaySpelling('SAP.F')).toBe('SAP.F');
  });

  it('writes an HKEX code at four digits, as the server stores it', () => {
    expect(displaySpelling('700.hk')).toBe('0700.HK');
    expect(displaySpelling('00700.HK')).toBe('0700.HK');
    expect(displaySpelling('09988.HK')).toBe('9988.HK');
    expect(displaySpelling('12345.HK')).toBe('12345.HK');
    expect(displaySpelling('0000.HK')).toBe('0000.HK');
  });

  it('folds what a Chinese IME types', () => {
    expect(displaySpelling('600519．ＳＨ')).toBe('600519.SH');
    expect(displaySpelling('600519。ss')).toBe('600519.SH');
  });
});

describe('index-ness', () => {
  it('routes on the caret spelling alone', () => {
    expect(isIndexFamilySpelling('^GSPC')).toBe(true);
    expect(isIndexFamilySpelling('000300.SH')).toBe(false);
    expect(isIndexFamilySpelling(null)).toBe(false);
  });

  it('reads a venue-listed CN index as an index and its stocks as stocks', () => {
    expect(isIndexListing('899050.BJ')).toBe(true);
    expect(isIndexListing('920000.BJ')).toBe(false);
    expect(isIndexListing('^HSI')).toBe(true);
    expect(isIndexListing('000300.SH')).toBe(true);
    expect(isIndexListing('000001.SS')).toBe(true);
    expect(isIndexListing('399001.SZ')).toBe(true);
    expect(isIndexListing('600519.SH')).toBe(false);
    expect(isIndexListing('000001.SZ')).toBe(false);
    expect(isIndexListing('AAPL')).toBe(false);
  });

  it('lets the row\'s asset class decide when it has one', () => {
    expect(isIndexListing('000001.SS', 'equity')).toBe(false);
    expect(isIndexListing('XYZ', 'index')).toBe(true);
  });

  it('gives an index level no currency and a listing its own', () => {
    expect(quoteCurrency('CNY', '000300.SH')).toBeNull();
    expect(quoteCurrency(null, '^GSPC')).toBeNull();
    expect(quoteCurrency(null, '600519.SH')).toBe('CNY');
    expect(quoteCurrency('USD', 'AAPL')).toBe('USD');
  });
});

describe('commodity codes', () => {
  it('reads a commodity as no stock, with every bar counted', () => {
    for (const code of ['GCUSD', 'ZCUSX', 'zcusx']) {
      expect(isUSEquity(code)).toBe(false);
      expect(regularHoursForSymbol(code)).toBeNull();
      expect(timezoneForSymbol(code)).toBe('America/New_York');
      expect(currencyForSymbol(code)).toBe('USD');
    }
    expect(isUSEquity('DFUSX')).toBe(true);
  });

  it('holds the codes the server does, and only those', () => {
    expect(Object.fromEntries(COMMODITY_CODES.map((code) => [code, minorUnitPlacesForSymbol(code)]))).toEqual(commodityCodes);
  });

  it('keeps the quarter cent of a price quoted in cents', () => {
    expect(quotePlaces('ZCUSX', { currency: 'USD', price: 4.4575 })).toBe(4);
    expect(quotePlaces('GCUSD', { currency: 'USD', price: 3646.7 })).toBe(2);
  });
});
