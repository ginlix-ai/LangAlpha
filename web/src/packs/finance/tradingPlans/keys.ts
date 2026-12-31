/**
 * The trading plans' query keys. A module of their own, since the trading
 * permission's hook reads them and needs nothing else of the plans.
 */
export const tradingPlanKeys = {
  all: ['trading-plans'] as const,
  list: () => [...tradingPlanKeys.all, 'list'] as const,
  detail: (planId: string) => [...tradingPlanKeys.all, 'detail', planId] as const,
};
