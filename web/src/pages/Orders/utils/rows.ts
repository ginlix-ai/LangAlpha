import { localDayStart } from '@/lib/format';
import { isOrderLive, type OrderAttempt } from '@/pages/ChatAgent/utils/api';

export interface OrderDay {
  /** Local midnight, or null for rows with no readable time. */
  start: number | null;
  orders: OrderAttempt[];
}

/** The ones that can still move, however old, then the rest by the local day
 *  they were proposed on. Both halves keep the server's order. One that settled
 *  between two pages is on both, and the later page read it last. */
export function groupOrders(listed: readonly OrderAttempt[]): { open: OrderAttempt[]; days: OrderDay[] } {
  const last = new Map(listed.map((order, i) => [order.attempt_id, i]));
  const orders = listed.filter((order, i) => last.get(order.attempt_id) === i);
  const days: OrderDay[] = [];
  for (const order of orders) {
    if (isOrderLive(order)) continue;
    const at = Date.parse(order.created_at ?? '');
    const start = Number.isNaN(at) ? null : localDayStart(at);
    const last = days.at(-1);
    if (last && last.start === start) last.orders.push(order);
    else days.push({ start, orders: [order] });
  }
  return { open: orders.filter(isOrderLive), days };
}
