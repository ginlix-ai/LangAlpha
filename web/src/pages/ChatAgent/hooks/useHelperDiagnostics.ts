/**
 * "Get diagnostics" in a machine's details: the ask and the wait for its
 * answer, given up when the details close. The answer is kept for the session
 * under the machine, so leaving the details and coming back still shows it.
 */
import { useEffect, useRef } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';
import type { HelperDiagnostics } from '@/types/api';

import { collectDiagnostics } from '../utils/helperDiagnostics';

export function useHelperDiagnostics(computerId: string) {
  const queryClient = useQueryClient();
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const key = queryKeys.computers.diagnostics(computerId);
  // A store, not a fetch: reading the last report on open could show log
  // lines asked for earlier, so only this session's ask fills it. Never
  // collected, since an unobserved query is dropped after five minutes and
  // the report would go with the details closed.
  const { data: report } = useQuery<HelperDiagnostics | null>({
    queryKey: key,
    queryFn: () => null,
    enabled: false,
    staleTime: Infinity,
    gcTime: Infinity,
  });
  const ask = useMutation({
    mutationFn: ({ logs }: { logs: boolean }) => {
      controller.current?.abort();
      const own = new AbortController();
      controller.current = own;
      const previous = queryClient.getQueryData<HelperDiagnostics | null>(key)?.collected_at ?? null;
      return collectDiagnostics(computerId, { logs, previous, signal: own.signal });
    },
    onSuccess: (answer) => queryClient.setQueryData(key, answer),
  });
  return { ask, report: report ?? null };
}
