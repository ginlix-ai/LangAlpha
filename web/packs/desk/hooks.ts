import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { deletePlan, fetchPrices, listPlans, setPlanStatus, type DeskPrice, type PlanStatus } from './api';
import { deskKeys } from './keys';

export function useDeskPlans(status: PlanStatus) {
  return useQuery({ queryKey: deskKeys.plans(status), queryFn: () => listPlans(status), staleTime: 15_000 });
}

/** Close or reopen a plan; every list refreshes, since a plan moves between them. */
export function useSetPlanStatus() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ planId, status }: { planId: string; status: 'open' | 'closed' }) => setPlanStatus(planId, status),
    onSettled: () => queryClient.invalidateQueries({ queryKey: deskKeys.all }),
  });
}

export function useDeletePlan() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (planId: string) => deletePlan(planId),
    onSettled: () => queryClient.invalidateQueries({ queryKey: deskKeys.all }),
  });
}

/**
 * The live price of one symbol, refreshed every minute while shown. Every card
 * asks on its own; the reads are cheap and cached per symbol.
 */
export function useDeskPrice(symbol: string | null): DeskPrice | null {
  const key = symbol ? symbol.trim().toUpperCase() : null;
  const { data } = useQuery({
    queryKey: deskKeys.prices(key ? [key] : []),
    queryFn: () => fetchPrices(key ? [key] : []),
    enabled: !!key,
    staleTime: 30_000,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
  });
  return key && data ? (data[key] ?? null) : null;
}
