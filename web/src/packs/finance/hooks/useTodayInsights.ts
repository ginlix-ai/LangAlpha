import { useQuery } from '@tanstack/react-query';
import { useLocale } from '@/hooks/useLocale';
import { queryKeys } from '@/lib/queryKeys';
import { fetchTodayInsights } from '@/pages/Dashboard/utils/api';
import type { RawInsight } from '@/pages/Dashboard/utils/insightFetch';

export type InsightRow = RawInsight & { market_insight_id: string; type: string; headline: string; summary: string };

/** Today's market briefs, newest first, in the language on screen. */
export function useTodayInsights() {
  const locale = useLocale();
  return useQuery({
    queryKey: queryKeys.insights.today(locale),
    queryFn: () => fetchTodayInsights(locale) as Promise<InsightRow[]>,
  });
}
