import type { TFunction } from 'i18next';
import type { OrderPlan } from '@/types/orders';
import { HIDDEN, hideFigures, money } from './format';

/** Why no plan covered an order, by the server's code (`why_not` in
 *  `src/packs/finance/trading_plans.py`). */
const MISS: Record<string, string> = {
  symbol: 'orders:plan.miss.symbol',
  unnamed: 'orders:plan.miss.unnamed',
  several_legs: 'orders:plan.miss.severalLegs',
  asset_class: 'orders:plan.miss.assetClass',
  brokerage: 'orders:plan.miss.brokerage',
  account: 'orders:plan.miss.account',
  unread: 'orders:plan.miss.unread',
  side: 'orders:plan.miss.side',
  short: 'orders:plan.miss.short',
  may_short: 'orders:plan.miss.mayShort',
  currency: 'orders:plan.miss.currency',
  no_limit_price: 'orders:plan.miss.noLimitPrice',
  no_quantity: 'orders:plan.miss.noQuantity',
  no_value: 'orders:plan.miss.noValue',
  sell_value: 'orders:plan.miss.sellValue',
  uncounted: 'orders:plan.miss.uncounted',
  buy_price: 'orders:plan.miss.buyPrice',
  sell_price: 'orders:plan.miss.sellPrice',
  quantity: 'orders:plan.miss.quantity',
  value: 'orders:plan.miss.value',
};

const FIGURES = new Set(['asked', 'limit', 'left']);

/** The plan an order went out under, or the one it fell outside of and why.
 *  `hidden` masks its figures, the name's too, where the page masks an order's. */
export function orderPlanText(t: TFunction, plan: OrderPlan, { locale, hidden = false }: { locale: string; hidden?: boolean }): string {
  const name = hidden ? hideFigures(plan.name) : plan.name;
  if (!plan.miss) return t('orders:plan.under', { name });
  const { code, params = {} } = plan.miss;
  // A share count carries no currency and stays as it was written.
  const figure = (value: string) => (hidden ? HIDDEN : params.asked ? money(value, params.currency, locale) : value);
  const figures = Object.entries(params).filter(([param]) => FIGURES.has(param)).map(([param, value]) => [param, figure(value)]);
  const reason = t(MISS[code] ?? 'orders:plan.miss.other', { ...params, ...Object.fromEntries(figures) });
  return t('orders:plan.outside', { name, reason });
}
