/**
 * Saving an owner's choice about their machine: whether a Mac stays awake on
 * power, whether a Linux helper is updated on its own. The answer shows at
 * once; a refusal puts the one field back, so another change to the row in
 * flight is left alone.
 */
import { useMutation, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';

import { apiErrorReason } from '@/api/errors';
import { toast } from '@/components/ui/use-toast';
import { queryKeys } from '@/lib/queryKeys';

import { setComputerKeepAwake, setHelperAutoUpdate } from '../utils/api';
import { cachedComputer, patchComputerRow } from './useComputers';

const SAVE = {
  keep_awake: (computerId: string, on: boolean) => setComputerKeepAwake(computerId, on),
  helper_auto_update: (computerId: string, on: boolean) => setHelperAutoUpdate(computerId, on),
};
type Choice = keyof typeof SAVE;

/** Null is "never asked" for keep awake, which the details show as the question again. */
function show(queryClient: QueryClient, computerId: string, field: Choice, value: boolean | null) {
  patchComputerRow(queryClient, computerId, (row) => ({ ssh: row.ssh && { ...row.ssh, [field]: value } }), (row) => !!row.ssh);
}

/** *failed* titles the toast. The caller's, so each surface loads only its own copy. */
export function useMachineChoice(field: Choice, failed: string) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ computerId, on }: { computerId: string; on: boolean }) => SAVE[field](computerId, on),
    onMutate: ({ computerId, on }) => {
      const before = cachedComputer(queryClient, computerId)?.ssh?.[field] ?? null;
      show(queryClient, computerId, field, on);
      return { before };
    },
    onError: (err, { computerId }, ctx) => {
      show(queryClient, computerId, field, ctx?.before ?? null);
      toast({ variant: 'destructive', title: failed, description: apiErrorReason(err, t) ?? undefined });
    },
    onSettled: () => queryClient.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
  });
}

export function useSetKeepAwake() {
  const { t } = useTranslation();
  return useMachineChoice('keep_awake', t('computer.keepAwake.failed', "Couldn't change keep awake"));
}
