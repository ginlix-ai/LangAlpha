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

import { setComputerKeepAwake } from '../utils/api';
import { cachedComputer, patchComputerRow } from './useComputers';

/** Null is "never asked", which the details show as the question again. */
function setKeepAwake(queryClient: QueryClient, computerId: string, value: boolean | null) {
  patchComputerRow(queryClient, computerId, (row) => ({ ssh: row.ssh && { ...row.ssh, keep_awake: value } }), (row) => !!row.ssh);
}

export function useSetKeepAwake() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ computerId, keepAwake }: { computerId: string; keepAwake: boolean }) =>
      setComputerKeepAwake(computerId, keepAwake),
    onMutate: ({ computerId, keepAwake }) => {
      const before = cachedComputer(queryClient, computerId)?.ssh?.keep_awake ?? null;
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
