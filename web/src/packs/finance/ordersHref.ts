/** The Brokerages view that lists orders: the pack's tab id and the `?view=` value links carry. */
export const ORDERS_VIEW = 'orders';

/** What an order's panel is addressed by in `?detail=`. */
export const ORDER_DETAIL_PREFIX = 'order:';

/**
 * A link to the user's orders, at one order's panel or one broker's orders
 * when named. The tab belongs to a pack, so a server without it shows the
 * brokerages instead.
 */
export function ordersHref({ attemptId, vendor }: { attemptId?: string; vendor?: string } = {}): string {
  const query = [`tab=brokerages`, `view=${ORDERS_VIEW}`];
  if (vendor) query.push(`vendor=${encodeURIComponent(vendor)}`);
  if (attemptId) query.push(`detail=${ORDER_DETAIL_PREFIX}${encodeURIComponent(attemptId)}`);
  return `/plugins?${query.join('&')}`;
}
