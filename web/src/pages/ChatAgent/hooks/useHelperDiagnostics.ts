/**
 * "Get diagnostics" in a machine's details: the ask and the wait for its
 * answer, given up when the details close. The last answer stays for the
 * session under the machine's key, so leaving the details and coming back
 * still shows it; only this session's asks fill it, since reading the last
 * report on open could show log lines asked for earlier.
 */
import { useEffect, useRef } from 'react';
import { useMutation, useMutationState } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';
import type { HelperDiagnostics } from '@/types/api';

import { collectDiagnostics } from '../utils/helperDiagnostics';

export function useHelperDiagnostics(computerId: string) {
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const mutationKey = queryKeys.computers.diagnostics(computerId);
  const ask = useMutation({
    mutationKey,
    // Kept for the session: an unobserved mutation is dropped after five
    // minutes, and the report would go with the details closed.
    gcTime: Infinity,
    mutationFn: ({ logs }: { logs: boolean }) => {
      controller.current?.abort();
      const own = new AbortController();
      controller.current = own;
      return collectDiagnostics(computerId, { logs, signal: own.signal });
    },
  });
  const reports = useMutationState({
    filters: { mutationKey, exact: true, status: 'success' },
    select: (mutation) => mutation.state.data as HelperDiagnostics,
  });
  return { ask, report: reports.at(-1) ?? null };
}
