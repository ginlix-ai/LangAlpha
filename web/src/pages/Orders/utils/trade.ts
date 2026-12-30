import type { OrderAttempt, OrderSummary } from '@/pages/ChatAgent/utils/api';

/**
 * The trade an attempt is about. A cancel, a replace or a confirm names the
 * order it acts on by id and little else, so its own terms are laid over that
 * order's: a rejected replace shows the price it asked for. What is traded
 * stays the order's, since a broker that restates it does so by a code. A
 * replace that changes the type states its own prices: the limit an order had
 * is nothing to the market order it becomes.
 */
export function tradeOf({ order, target_order: target }: OrderAttempt): OrderSummary | null {
  if (!target) return order;
  const own = Object.entries(order ?? {}).filter(([, value]) => value != null);
  const retyped = !!order?.order_type && order.order_type !== target.order_type;
  return {
    ...target,
    ...(retyped && { limit_price: null, stop_price: null }),
    ...Object.fromEntries(own),
    instrument: target.instrument ?? order?.instrument,
    asset_class: target.asset_class ?? order?.asset_class,
  };
}
