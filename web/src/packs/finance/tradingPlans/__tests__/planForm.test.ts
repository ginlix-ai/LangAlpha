// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { currencyOf, draftOf, termsOf, type PlanDraft } from '../planForm';
import { moneyEndsAt } from '../planWords';
import { terms } from './fixtures';

const NOW = Date.parse('2026-12-30T12:00:00Z');
const read = (change: Partial<PlanDraft>, was = terms()) => termsOf({ ...draftOf(was), ...change }, was, NOW);

describe('the limits a person typed, as the plan they save', () => {
  it('writes back exactly what it read when nothing changed', () => {
    for (const was of [
      terms(),
      terms({ symbols: null, markets: ['us'], asset_classes: null, max_buy_price: null, currency: 'USD', max_value: '5000' }),
      terms({ brokerage: 'moomoo', account: '12345678', expires_at: '2027-01-29T10:30:00Z' }),
    ]) expect(read({}, was)).toEqual({ terms: was });
  });

  it('reads an empty field as no limit and an odd one as a mistake', () => {
    expect(read({ quantity: '', buyPrice: '1,250.50' }).terms).toMatchObject({ max_quantity: null, max_buy_price: '1250.50' });
    for (const quantity of ['0', '-5', 'ten', '1e9']) expect(read({ quantity }).mistake).toEqual({ problem: 'notNumber', field: 'quantity' });
  });

  it('takes a comma only where it groups thousands', () => {
    // "0,5" read as 05 would let ten times the amount through.
    for (const buyPrice of ['0,5', '1250,50', '1.250,50', '12,50,000', ',500']) {
      expect(read({ buyPrice }).mistake).toEqual({ problem: 'notNumber', field: 'buyPrice' });
    }
    expect(read({ buyPrice: ' 1,250,000 ' }).terms?.max_buy_price).toBe('1250000');
  });

  it('parts symbols at a separator and not at a space', () => {
    expect(read({ symbols: 'AAPL, 0700.HK，TSLA、NVDA; ES MAR27,' }).terms?.symbols).toEqual(['AAPL', '0700.HK', 'TSLA', 'NVDA', 'ES MAR27']);
  });

  it('drops a price nothing on the form still shows', () => {
    // Two kinds of instrument, and a side with no buy in it.
    expect(read({ kinds: ['equity', 'option'] }).terms?.max_buy_price).toBeNull();
    expect(read({ sides: ['sell'] }).terms?.max_buy_price).toBeNull();
  });

  it('allows short sales only with a side that sells', () => {
    expect(read({ sides: ['buy', 'sell'], allowShort: true }).terms?.allow_short).toBe(true);
    expect(read({ sides: ['buy'], allowShort: true }).terms?.allow_short).toBe(false);
  });

  it('leaves the currency to the symbols once they are others', () => {
    expect(read({ symbols: '0700.HK' }).terms).toMatchObject({ symbols: ['0700.HK'], currency: null });
    expect(read({ symbols: '' })).toMatchObject({ terms: { symbols: null, currency: 'USD' } });
    expect(read({ symbols: '', currency: '' })).toEqual({ mistake: { problem: 'needCurrency', field: 'currency' } });
    // The field shows what is sent: empty for other symbols, and what is typed there, the same one too.
    const other = { ...draftOf(terms()), symbols: '0700.HK' };
    expect(currencyOf(other, terms())).toBe('');
    expect(read({ symbols: 'ES JUN27', currency: 'usd' }).terms?.currency).toBe('USD');
  });

  it('counts the whole of the last day and refuses one gone by', () => {
    const until = read({ until: '2027-01-29', endsAt: null }).terms?.expires_at;
    expect(new Date(until as string).getHours()).toBe(23);
    expect(read({ until: '2026-12-01', endsAt: null })).toEqual({ mistake: { problem: 'past', field: 'until' } });
  });

  it('keeps the hour a plan came with until a day is picked, the same one too', () => {
    const was = terms({ expires_at: '2027-01-29T10:30:00Z' });
    expect(read({}, was).terms?.expires_at).toBe('2027-01-29T10:30:00Z');
    const picked = read({ until: draftOf(was).until, endsAt: null }, was).terms?.expires_at;
    expect(new Date(picked as string).getHours()).toBe(23);
  });

  it('drops the account with the brokerage it is at', () => {
    const was = terms({ brokerage: 'moomoo', account: '12345678' });
    expect(read({ brokerage: '' }, was).terms).toMatchObject({ brokerage: null, account: null });
    expect(read({ brokerage: 'robinhood' }, was).terms?.account).toBeNull();
  });

  it('needs a side and a kind', () => {
    expect(read({ sides: [] })).toEqual({ mistake: { problem: 'needSide', field: 'sides' } });
    expect(read({ kinds: [] })).toEqual({ mistake: { problem: 'needKind', field: 'kinds' } });
  });
});

describe('where the money limit ends a plan before its count does', () => {
  const at = (over: Parameters<typeof terms>[0]) => moneyEndsAt(terms({ max_buy_price: '480', max_quantity: '60', max_value: '19200', ...over }))?.units ?? null;

  it('counts what the money buys at the plan\'s price', () => {
    expect(at({})).toBe(40);
    expect(at({ max_value: '5000' })).toBe(10.41);
    expect(at({ max_value: '300' })).toBe(0.62);
    expect(at({ max_value: '2' })).toBe(0.004166);
    expect(at({ asset_classes: ['crypto'], max_buy_price: '80000', max_value: '1000' })).toBe(0.0125);
  });

  it('is silent where they agree, or one price does not speak for every order', () => {
    expect(at({ max_quantity: '40' })).toBeNull();
    expect(at({ max_value: null })).toBeNull();
    expect(at({ max_buy_price: null })).toBeNull();
    expect(at({ sides: ['buy', 'sell'], min_sell_price: '500' })).toBeNull();
    // Each sell asks under a money limit, so none is counted against it.
    expect(at({ sides: ['sell'], max_buy_price: null, min_sell_price: '480' })).toBeNull();
    // A contract costs its price times what it stands for.
    expect(at({ asset_classes: ['option'] })).toBeNull();
    expect(at({ asset_classes: null })).toBeNull();
  });
});
