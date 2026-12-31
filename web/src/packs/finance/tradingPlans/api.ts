import { api } from '@/api/client';
import { apiErrorStatus } from '@/api/errors';
import type { PlanStatus, PlanTerms, StoredTradingPlan } from './types';

const BASE = '/api/v1/users/me/trading-plans';

/** The plans orders can go out under, and the ones paused. */
export async function getTradingPlans(): Promise<StoredTradingPlan[]> {
  try {
    const { data } = await api.get<{ items: StoredTradingPlan[] }>(BASE);
    return data.items;
  } catch (err) {
    // A server from before plans has none.
    if (apiErrorStatus(err) === 404) return [];
    throw err;
  }
}

export async function getTradingPlan(planId: string): Promise<StoredTradingPlan> {
  const { data } = await api.get<StoredTradingPlan>(`${BASE}/${encodeURIComponent(planId)}`);
  return data;
}

/** Only while the plan waits: a 409 says it was answered. */
export async function updatePlanTerms(planId: string, terms: PlanTerms): Promise<StoredTradingPlan> {
  const { data } = await api.put<StoredTradingPlan>(`${BASE}/${encodeURIComponent(planId)}/terms`, terms);
  return data;
}

export async function updatePlanStatus(
  planId: string,
  status: Extract<PlanStatus, 'active' | 'paused' | 'stopped'>,
): Promise<StoredTradingPlan> {
  const { data } = await api.patch<StoredTradingPlan>(`${BASE}/${encodeURIComponent(planId)}`, { status });
  return data;
}
