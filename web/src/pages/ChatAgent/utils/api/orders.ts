import { api } from '@/api/client';
import type {
  OrderAction,
  OrderAssetClass,
  OrderFailure,
  OrderRationale,
  OrderMode,
  OrderMoney,
  OrderPlan,
  OrderStatus,
  OrderSummary,
} from '@/types/orders';

/**
 * The order attempt ledger, read-only. One row is the authorization state of
 * one order call: what the model asked for, what the user decided, and what
 * the broker answered.
 *
 * The order vocabulary itself lives in `@/types/orders`, shared with the SSE
 * interrupt and receipt: the row a person reads on the Orders page and the
 * card that stopped the call are the same order seen twice.
 */

export type {
  OrderAction,
  OrderAssetClass,
  OrderFailure,
  OrderInstrument,
  OrderMoney,
  OrderSide,
  OrderStatus,
  OrderSummary,
  OrderTimeInForce,
  OrderType,
} from '@/types/orders';
export { ORDER_ASSET_CLASSES, ORDER_STATUSES } from '@/types/orders';

/**
 * What the list is filtered by: whether an order can still move and, if not,
 * whether it traded. The server decides which an order is, since one cancelled
 * part way did trade and its status alone does not say so.
 */
export const ORDER_STATES = ['open', 'filled', 'unfilled', 'handed_off'] as const;
export type OrderState = (typeof ORDER_STATES)[number];

const OPEN_STATUSES: ReadonlySet<OrderStatus> = new Set([
  'proposed',
  'approved',
  'submitting',
  'submitted',
  'pending_confirm',
  'working',
  'partially_filled',
  // The server still reconciles an unknown row against the vendor's list,
  // so a surface watching one keeps polling until it settles.
  'unknown',
]);

/**
 * Whether the ledger can still move this row: the broker is holding the order,
 * or nobody has answered the proposal yet. Everything else is where the order
 * ended, so a surface watching one has nothing left to ask for.
 */
export function isOrderOpen(status: OrderStatus | null | undefined): boolean {
  return !!status && OPEN_STATUSES.has(status);
}

/**
 * Whether anything still reads this order. An order placed elsewhere is read
 * only while the agent waits on it, so its status can be an open one that
 * nothing will ever move; only the server knows which.
 */
export function isOrderLive(order: Pick<OrderAttempt, 'status' | 'is_open'>): boolean {
  return order.is_open ?? isOrderOpen(order.status);
}

/**
 * A fill figure the vendor reports, or null when it is reporting none.
 *
 * An order still working comes back with a filled quantity of 0 and an average
 * price of 0, which is the vendor saying nothing has happened yet rather than
 * an answer: "Average fill price 0" is not a price, and the status already
 * says the order is working. So a zero here reads as absent, the same way a
 * missing field does.
 */
export function fillFigure(value: string | number | null | undefined): string | null {
  if (value == null) return null;
  const written = String(value).trim();
  if (!written) return null;
  const parsed = Number(written);
  return Number.isFinite(parsed) && parsed === 0 ? null : written;
}

/** A later call on an order that the broker took. */
export interface OrderAmendment {
  attempt_id: string;
  action: OrderAction;
  order: OrderSummary | null;
  dispatched_at: string | null;
  /** The plan that let it out, or with a `miss` the one it fell outside of. */
  plan?: OrderPlan | null;
  rationale?: OrderRationale | null;
}

/** Why an open order's status may be old: its brokerage connection is gone, which
 *  signing in again puts right, or a working one is giving no answer. */
export type OrderStaleReason = 'disconnected' | 'unanswered';

export interface OrderAttempt {
  attempt_id: string;
  thread_id: string | null;
  turn_index?: number | null;
  workspace_id: string | null;
  conversation_response_id: string | null;
  vendor: string;
  server: string | null;
  tool: string | null;
  action: OrderAction | null;
  mode: OrderMode | null;
  account_ref: string | null;
  asset_class: OrderAssetClass | null;
  order: OrderSummary | null;
  status: OrderStatus;
  approval_required: boolean;
  plan?: OrderPlan | null;
  rationale?: OrderRationale | null;
  decided_at: string | null;
  decision_message: string | null;
  /** When its approval was spent. Only `dispatched_at` says it left for the broker. */
  executed_at: string | null;
  dispatched_at?: string | null;
  completed_at: string | null;
  vendor_order_id: string | null;
  /** What the vendor has filled, as reconciliation last read it back. Absent
   *  until the broker reports a fill, and a decimal string for the same reason
   *  every price here is one. */
  filled_qty: string | null;
  avg_fill_price: string | null;
  fees: OrderMoney | null;
  /** The vendor deep link that finishes a staged instruction, when there is
   *  one: the order does not exist until the user opens it there. */
  action_url: string | null;
  route: Record<string, string> | null;
  failure: OrderFailure | null;
  parent_attempt_id: string | null;
  /** The order this call acts on. A cancel names only an id, so this is what a
   *  row about one is drawn from. */
  target_order?: OrderSummary | null;
  /** What was asked of this order since, oldest first. Such a call has no row
   *  of its own: its status is the order's. */
  amendments?: OrderAmendment[];
  /** Whether it can still move, as the list is ordered and filtered by. */
  is_open?: boolean;
  /** Set when `status` is only how the order stood at `updated_at`. */
  stale_reason?: OrderStaleReason | null;
  created_at: string | null;
  updated_at: string | null;
  /** When a complete vendor listing first lacked this order. An end the
   *  vendor named clears it and an end read from absence keeps it, so on a
   *  handed-off attempt null means the vendor said how it ended. */
  unlisted_at?: string | null;
}

export interface OrderPage {
  items: OrderAttempt[];
  next_cursor: string | null;
}

export interface OrderFilters {
  vendor?: string | null;
  mode?: OrderMode | null;
  state?: OrderState | null;
  asset_class?: OrderAssetClass | null;
}

/**
 * The filters as the server reads them. An unset facet is left off entirely
 * rather than sent empty, so it is also what the list's cache key is keyed on:
 * two filter sets that ask the same question share one cached list.
 */
export function ordersQueryParams(filters: OrderFilters): Record<string, string> {
  const params: Record<string, string> = {};
  if (filters.vendor) params.vendor = filters.vendor;
  if (filters.mode) params.mode = filters.mode;
  if (filters.state) params.state = filters.state;
  if (filters.asset_class) params.asset_class = filters.asset_class;
  return params;
}

export async function getOrders(
  filters: OrderFilters = {},
  cursor?: string | null,
  limit = 50,
): Promise<OrderPage> {
  const { data } = await api.get<OrderPage>('/api/v1/orders', {
    params: { ...ordersQueryParams(filters), limit, ...(cursor && { cursor }) },
  });
  return { items: data.items ?? [], next_cursor: data.next_cursor ?? null };
}

/** The values each filter takes across everything the user ever ordered. */
export interface OrderFacets {
  vendors: string[];
  modes: OrderMode[];
  asset_classes: OrderAssetClass[];
  handed_off: boolean;
}

export async function getOrderFacets(): Promise<OrderFacets> {
  const { data } = await api.get<OrderFacets>('/api/v1/orders/facets');
  return data;
}

export async function getOrder(attemptId: string): Promise<OrderAttempt> {
  const { data } = await api.get<OrderAttempt>(
    `/api/v1/orders/${encodeURIComponent(attemptId)}`,
  );
  return data;
}
