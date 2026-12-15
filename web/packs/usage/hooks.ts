import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { getUsage, type UsageRange } from './api';

/** The usage pack's query keys, under one prefix. */
export const usageKeys = {
  all: ['usage'] as const,
  range: (days: UsageRange) => [...usageKeys.all, days] as const,
};

/** The person's spend over a range; the last range stays on screen while the next loads. */
export function useUsage(days: UsageRange) {
  return useQuery({
    queryKey: usageKeys.range(days),
    queryFn: () => getUsage(days),
    staleTime: 60_000,
    placeholderData: keepPreviousData,
  });
}
