import type { PlanTerms, StoredTradingPlan } from '../types';

export const terms = (over: Partial<PlanTerms> = {}): PlanTerms => ({
  mode: 'live',
  sides: ['buy'],
  allow_short: false,
  asset_classes: ['equity'],
  symbols: ['AAPL'],
  markets: null,
  max_buy_price: '400',
  min_sell_price: null,
  max_quantity: '100',
  max_value: null,
  currency: 'USD',
  brokerage: null,
  account: null,
  this_workspace_only: true,
  expires_at: null,
  ...over,
});

export const plan = (over: Partial<StoredTradingPlan> = {}): StoredTradingPlan => ({
  plan_id: 'p1',
  name: 'Buy Apple below $400',
  reason: 'Room for three buys.',
  status: 'proposed',
  edited: false,
  terms: terms(),
  asked_short: false,
  workspace_id: 'w1',
  thread_id: 't1',
  status_reason: null,
  expired: false,
  used_quantity: '0',
  used_value: '0',
  decided_at: null,
  created_at: '2026-12-30T00:00:00Z',
  ...over,
});
