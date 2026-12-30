import { Navigate, useSearchParams } from 'react-router';
import { ORDERS_VIEW } from '@/packs/finance/ordersHref';
import type { OrderState } from '@/pages/ChatAgent/utils/api';

/**
 * `/orders`, which orders had to themselves before they moved under
 * Brokerages. Messages and saved tabs still carry it, so the filters and the
 * open order come along, the `status` it filtered by as the state it is now.
 */
const STATE_OF: Record<string, OrderState> = {
  awaiting: 'open',
  open: 'open',
  filled: 'filled',
  cancelled: 'unfilled',
  expired: 'unfilled',
  rejected: 'unfilled',
  failed: 'unfilled',
  handed_off: 'handed_off',
};

export default function OrdersRedirect() {
  const [params] = useSearchParams();
  const next = new URLSearchParams(params);
  next.set('tab', 'brokerages');
  next.set('view', ORDERS_VIEW);
  const state = STATE_OF[next.get('status') ?? ''];
  next.delete('status');
  if (state) next.set('state', state);
  return <Navigate replace to={`/plugins?${next}`} />;
}
