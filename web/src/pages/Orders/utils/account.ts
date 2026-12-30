import type { OrderAttempt } from '@/pages/ChatAgent/utils/api';
import { maskAccountId } from '@/pages/ChatAgent/utils/directTools';

/** Whose account, in the broker's name for it, or the end of its number where it has none. */
export function accountLabel(order: OrderAttempt, vendorLabel: string): string {
  const account = order.order?.broker_label || (order.account_ref ? maskAccountId(order.account_ref) : '');
  return [vendorLabel, account].filter(Boolean).join(' · ');
}
