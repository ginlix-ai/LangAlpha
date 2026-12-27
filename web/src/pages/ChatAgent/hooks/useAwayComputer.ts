import { useQuery } from '@tanstack/react-query';

import type { Computer } from '@/types/api';

import { AWAY_REFETCH_MS } from '../utils/computerAway';
import { computersList } from './useComputers';

/**
 * One machine that did not answer, read afresh as its failure shows and again
 * while it does, so the card follows it back. Undefined until a read lands and
 * after one that failed: the list from before may call it connected.
 */
export function useAwayComputer(computerId: string): Computer | null | undefined {
  const { data, isFetchedAfterMount, isRefetchError } = useQuery({
    ...computersList(),
    refetchOnMount: 'always',
    refetchInterval: AWAY_REFETCH_MS,
    select: (list) => list.computers.find((c) => c.computer_id === computerId) ?? null,
  });
  return isFetchedAfterMount && !isRefetchError ? data : undefined;
}
