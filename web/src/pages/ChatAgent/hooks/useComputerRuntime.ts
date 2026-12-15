import { useMutation, useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import type { SshRuntimeChoice } from '@/types/api';
import { setComputerRuntime, upgradeComputerRuntime } from '../utils/api';
import { patchComputerStatusInCaches } from '../utils/warmWorkspace';

export function useSetComputerRuntime(id: string) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (value: SshRuntimeChoice) => setComputerRuntime(id, value),
    onSuccess: () => client.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
  });
}

export function useUpgradeComputerRuntime(id: string) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: () => upgradeComputerRuntime(id),
    onSuccess: result => patchComputerStatusInCaches(client, id, result.status),
    onSettled: async () => {
      await Promise.all([
        client.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
        client.invalidateQueries({ queryKey: queryKeys.workspaces.lists() }),
      ]);
    },
  });
}
