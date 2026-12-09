/**
 * Saving whether a Mac stays awake on power, wherever it is asked. The answer
 * shows at once; a refusal puts the one field back, so another change to the
 * row in flight is left alone.
 */
import { useMutation, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';

import { apiErrorReason } from '@/api/errors';
import { toast } from '@/components/ui/use-toast';
import { queryKeys } from '@/lib/queryKeys';
import type { ComputersResponse } from '@/types/api';

import { setComputerKeepAwake } from '../utils/api';

/** Null is "never asked", which the details show as the question again. */
function setKeepAwake(queryClient: QueryClient, computerId: string, value: boolean | null) {
  queryClient.setQueriesData<ComputersResponse | undefined>(
    { queryKey: queryKeys.computers.lists() },
    (prev) => !prev?.computers ? prev : {
      ...prev,
      computers: prev.computers.map((c) =>
        c.computer_id === computerId && c.ssh ? { ...c, ssh: { ...c.ssh, keep_awake: value } } : c,
      ),
    },
  );
}

function keepAwakeOf(queryClient: QueryClient, computerId: string): boolean | null {
  return queryClient
    .getQueriesData<ComputersResponse | undefined>({ queryKey: queryKeys.computers.lists() })
    .flatMap(([, data]) => data?.computers ?? [])
    .find((c) => c.computer_id === computerId)?.ssh?.keep_awake ?? null;
}

export function useSetKeepAwake() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ computerId, keepAwake }: { computerId: string; keepAwake: boolean }) =>
      setComputerKeepAwake(computerId, keepAwake),
    onMutate: ({ computerId, keepAwake }) => {
      const before = keepAwakeOf(queryClient, computerId);
      setKeepAwake(queryClient, computerId, keepAwake);
      return { before };
    },
    onError: (err, { computerId }, ctx) => {
      setKeepAwake(queryClient, computerId, ctx?.before ?? null);
      toast({
        variant: 'destructive',
        title: t('computer.keepAwake.failed', "Couldn't change keep awake"),
        description: apiErrorReason(err, t) ?? undefined,
      });
    },
    onSettled: () => queryClient.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
  });
}
