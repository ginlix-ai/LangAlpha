import { describe, expect, it } from 'vitest';
import { PORTFOLIO_ITEM, itemLabel, quoteRef } from '../desktopItems';

const nvda = { symbol: 'NVDA', kind: 'stock' } as const;

describe('quoteRef', () => {
  it('reads a caret spelling as an index, asked for bare', () => {
    expect(quoteRef('^GSPC')).toEqual({ symbol: 'GSPC', kind: 'index' });
    expect(quoteRef('^n225')).toEqual({ symbol: 'N225', kind: 'index' });
  });

  it('reads the bare US index families as indices, as the shell does', () => {
    expect(quoteRef('vix')).toEqual({ symbol: 'VIX', kind: 'index' });
  });

  it('keeps anything else a stock in its spelling', () => {
    expect(quoteRef(' nvda ')).toEqual({ symbol: 'NVDA', kind: 'stock' });
    expect(quoteRef('600519.SH')).toEqual({ symbol: '600519.SH', kind: 'stock' });
  });

  it('takes the kind it is given', () => {
    expect(quoteRef('^gspc', 'index')).toEqual({ symbol: 'GSPC', kind: 'index' });
    expect(quoteRef(' brk.b ', 'stock')).toEqual({ symbol: 'BRK.B', kind: 'stock' });
    expect(quoteRef('VIX', 'stock')).toEqual({ symbol: 'VIX', kind: 'stock' });
  });
});

describe('itemLabel', () => {
  const t = (key: string) => `t:${key}`;

  it('names the portfolio and the known indices, and spells the rest', () => {
    expect(itemLabel(PORTFOLIO_ITEM, t)).toBe('t:settings:desktop.itemPortfolio');
    expect(itemLabel({ symbol: 'GSPC', kind: 'index' }, t)).toBe('t:marketIndex.GSPC.long');
    expect(itemLabel({ symbol: 'N225', kind: 'index' }, t)).toBe('^N225');
    expect(itemLabel(nvda, t)).toBe('NVDA');
  });
});
