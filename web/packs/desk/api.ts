import { api } from '@/api/client';

/** The pack's routes, `/api/v1/desk/*` (`packs/desk/routes.py` on the server). */
const BASE = '/api/v1/desk';

export type Side = 'long' | 'short';
export type PlanStatus = 'open' | 'closed' | 'superseded';

/** One setup as `TrackPlan` recorded it; `r_multiples` is the server's, per target. */
export interface DeskSetup {
  label: string;
  side: Side;
  entry_low: number;
  entry_high: number | null;
  trigger: string | null;
  stop: number;
  targets: number[];
  window: string | null;
  kill_if: string | null;
  counter_trend: boolean;
  r_multiples?: number[];
}

export interface DeskEvent {
  when: string;
  title: string;
  action: string | null;
}

export interface DeskPlan {
  plan_id: string;
  workspace_id: string | null;
  thread_id: string | null;
  instrument: string;
  /** The symbol live prices are read by; null when no symbol quotes the plan's venue. */
  quote_symbol: string | null;
  venue: string;
  /** The price on the venue when the plan was written; null for plans recorded before it was kept. */
  reference_price: number | null;
  headline: string;
  bias: string;
  /** `YYYY-MM-DD`, the last day the plan holds. */
  valid_until: string;
  setups: DeskSetup[];
  rules: string[];
  events: DeskEvent[];
  file_path: string | null;
  status: PlanStatus;
  created_at: string;
}

export async function listPlans(status: PlanStatus = 'open'): Promise<DeskPlan[]> {
  const { data } = await api.get(`${BASE}/plans`, { params: { status } });
  return (data as { plans: DeskPlan[] }).plans;
}

export async function setPlanStatus(planId: string, status: 'open' | 'closed'): Promise<DeskPlan> {
  const { data } = await api.patch(`${BASE}/plans/${encodeURIComponent(planId)}`, { status });
  return data as DeskPlan;
}

export async function deletePlan(planId: string): Promise<void> {
  await api.delete(`${BASE}/plans/${encodeURIComponent(planId)}`);
}

/** A live price, as the snapshot route returns it. */
export interface DeskPrice {
  symbol: string;
  price: number | null;
  change_percent: number | null;
}

/**
 * Live prices for the plans' symbols, in one read of the market-data
 * snapshots route. A symbol the feed does not know is simply absent.
 */
export async function fetchPrices(symbols: readonly string[]): Promise<Record<string, DeskPrice>> {
  if (!symbols.length) return {};
  const { data } = await api.get('/api/v1/market-data/snapshots/stocks', { params: { symbols: symbols.join(',') } });
  const rows = ((data as { snapshots?: DeskPrice[] })?.snapshots ?? []).filter((r) => r && typeof r.symbol === 'string');
  return Object.fromEntries(rows.map((r) => [r.symbol.toUpperCase(), r]));
}
