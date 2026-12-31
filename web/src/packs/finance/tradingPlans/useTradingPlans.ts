import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { retryUnlessClientError } from '@/api/errors';
import { tradingPlanKeys } from './keys';
import { getTradingPlan, getTradingPlans, updatePlanStatus, updatePlanTerms } from './api';
import type { PlanTerms, StoredTradingPlan } from './types';

/** Reread on every mount and focus: an order from any chat moves what is left of a plan. */
export function useTradingPlans() {
  return useQuery({
    queryKey: tradingPlanKeys.list(),
    queryFn: getTradingPlans,
    staleTime: 0,
    retry: retryUnlessClientError,
  });
}

/** One plan as it stands, for a card drawn from what the turn said about it.
 *  Once `enabled` ends it gives the last it read, and asks no more. */
export function useTradingPlan(planId: string, enabled: boolean) {
  return useQuery({
    queryKey: tradingPlanKeys.detail(planId),
    queryFn: () => getTradingPlan(planId),
    enabled,
    staleTime: 0,
    retry: retryUnlessClientError,
  });
}

/** Both writes show nothing until the server has taken them: a limit or a stop
 *  drawn early is one the user would rely on. */
function usePlanWrite<V>(write: (vars: V) => Promise<StoredTradingPlan>) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: write,
    onSuccess: async (plan) => {
      const key = tradingPlanKeys.detail(plan.plan_id);
      await queryClient.cancelQueries({ queryKey: key });
      queryClient.setQueryData(key, plan);
    },
    // After a failure too: a 409 means the plan moved somewhere else.
    onSettled: () => queryClient.invalidateQueries({ queryKey: tradingPlanKeys.all }),
  });
}

export function useUpdatePlanTerms(planId: string) {
  return usePlanWrite((terms: PlanTerms) => updatePlanTerms(planId, terms));
}

export function useUpdatePlanStatus() {
  return usePlanWrite(({ planId, status }: { planId: string; status: 'active' | 'paused' | 'stopped' }) =>
    updatePlanStatus(planId, status));
}
