/**
 * The payloads of the wakeup kinds the market adds, as the server sends them
 * (`src/packs/finance/wakeups/`): a price crossing a level or moving, and an
 * order filling or ending. They reach a wakeup through `PackWakeupFields`.
 */

export type OrderOutcome =
  | 'filled'
  | 'partial'
  | 'partial_cancelled'
  | 'cancelled'
  | 'rejected'
  | 'failed'
  | 'partial_expired'
  | 'expired'
  | 'confirmed'
  | 'handed_off';

export interface WakeupPrice {
  symbol: string;
  kind: 'above' | 'below' | 'pct_up' | 'pct_down';
  value: number;
  pct_from: 'previous_close' | 'now' | null;
  armed_price: number | null;
  fired_price: number | null;
  /** While armed, the price the monitor last read and the level it fires at. */
  last?: number | null;
  level?: number | null;
  expires_at?: string | null;
}

export interface WakeupOrder {
  vendor_order_id: string;
  summary: string;
  outcome?: OrderOutcome | null;
  filled_qty?: number | null;
  qty?: number | null;
  avg_fill_price?: number | null;
  currency?: string | null;
  reason?: string | null;
}
