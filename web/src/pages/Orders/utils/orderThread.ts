import type { OrderAttempt } from '@/pages/ChatAgent/utils/api';
import type { LocationState } from '@/pages/ChatAgent/components/chatView/types';

/** A cached order can outlive an edit that reused the same turn number. */
export function orderThreadState(order: OrderAttempt): LocationState | undefined {
  if (order.turn_index == null) return undefined;
  return { focusTurn: order.turn_index, focusRunId: order.conversation_response_id ?? undefined };
}
