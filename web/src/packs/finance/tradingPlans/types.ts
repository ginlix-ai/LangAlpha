import type { OrderAssetClass, OrderFile } from '@/types/orders';

/** The kinds a plan can cover; a spread and an unread order never fit one. */
export type PlanAssetClass = Exclude<OrderAssetClass, 'option_combo' | 'other'>;

/** `buy` covers buying back a short. */
export type PlanSide = 'buy' | 'sell';

/** Real money or a brokerage's simulated account, never both. */
export type PlanMode = 'live' | 'paper';

export type PlanStatus = 'proposed' | 'active' | 'paused' | 'stopped' | 'rejected' | 'refused';

/** What a plan allows. A null limit does not apply. Amounts arrive as text, as an order's do. */
export interface PlanTerms {
  mode: PlanMode;
  sides: PlanSide[];
  /** Off until the user turns it on, whatever the agent asked for. */
  allow_short: boolean;
  asset_classes: PlanAssetClass[] | null;
  symbols: string[] | null;
  markets: string[] | null;
  max_buy_price: string | null;
  min_sell_price: string | null;
  max_quantity: string | null;
  max_value: string | null;
  currency: string | null;
  brokerage: string | null;
  account: string | null;
  this_workspace_only: boolean;
  expires_at: string | null;
}

/** A plan as its card carries it, on the interrupt and on the result. */
export interface TradingPlan {
  plan_id: string;
  name: string;
  reason: string;
  status: PlanStatus;
  terms: PlanTerms;
  /** The agent asked for short sales. */
  asked_short: boolean;
  /** What the plan rests on. Absent on a card from before plans kept files. */
  files?: OrderFile[];
}

/** A plan as the user's own list has it. */
export interface StoredTradingPlan extends TradingPlan {
  /** The user changed the limits, so `reason` tells of others. */
  edited: boolean;
  workspace_id: string | null;
  thread_id: string | null;
  /** Why it is not in force: `level` for a stricter trading permission. */
  status_reason: string | null;
  expired: boolean;
  /** What its orders have taken, null where one cannot be counted. */
  used_quantity: string | null;
  used_value: string | null;
  decided_at: string | null;
  created_at: string;
}
