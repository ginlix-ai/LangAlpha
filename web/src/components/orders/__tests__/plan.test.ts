// @vitest-environment node
import { describe, expect, it } from 'vitest';
import i18n from '@/i18n';
import { orderPlanText } from '../plan';

const text = (miss?: { code: string; params?: Record<string, string> }, hidden = false) =>
  orderPlanText(i18n.getFixedT('en-US'), { plan_id: 'p', name: 'Apple', miss }, { locale: 'en-US', hidden });

describe('what an order card says of a plan', () => {
  it('names the plan it went out under, or the limit it broke', () => {
    expect(text()).toBe('Under your plan “Apple”');
    expect(text({ code: 'buy_price', params: { asked: '412', limit: '400', currency: 'USD' } }))
      .toBe('Outside your plan “Apple”. $412.00 is above its $400.00 limit.');
    expect(text({ code: 'quantity', params: { limit: '100', left: '40' } }))
      .toBe('Outside your plan “Apple”. It has 40 of 100 left.');
  });

  it('masks its figures where the page masks an order\'s', () => {
    expect(text({ code: 'value', params: { asked: '412', limit: '400', currency: 'USD' } }, true))
      .toBe('Outside your plan “Apple”. This would bring it to ••••, over its •••• limit.');
    expect(text({ code: 'quantity', params: { limit: '100', left: '40' } }, true))
      .toBe('Outside your plan “Apple”. It has •••• of •••• left.');
    expect(text({ code: 'symbol', params: { symbol: 'TSLA' } }, true)).toBe("Outside your plan “Apple”. It doesn't cover TSLA.");
  });

  it('masks the figures a plan is named by', () => {
    const named = (miss?: { code: string }) =>
      orderPlanText(i18n.getFixedT('en-US'), { plan_id: 'p', name: 'Buy 100 AAPL below $400', miss }, { locale: 'en-US', hidden: true });
    expect(named()).toBe('Under your plan “Buy •••• AAPL below $••••”');
    expect(named({ code: 'side' })).toContain('“Buy •••• AAPL below $••••”');
    expect(orderPlanText(i18n.getFixedT('en-US'), { plan_id: 'p', name: '每周买入３２１股' }, { locale: 'en-US', hidden: true }))
      .toBe('Under your plan “每周买入••••股”');
  });

  it('still says something of a reason a newer server gives', () => {
    expect(text({ code: 'new_rule' })).toBe("Outside your plan “Apple”. This order doesn't fit its limits.");
  });
});
