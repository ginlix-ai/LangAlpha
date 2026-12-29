import { useIsMutating, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useComputer } from './useComputers';
import { queryKeys } from '@/lib/queryKeys';
import type { ComputersResponse, SshRuntimeChoice } from '@/types/api';
import { getRuntimeDetails, previewRuntime, checkComputerRuntime, repairComputerRuntime, setComputerRuntime, turnOnAutomaticStart, upgradeComputerRuntime, type RuntimeHealth } from '../utils/api';
import { patchComputerStatusInCaches } from '../utils/warmWorkspace';

export function useSetComputerRuntime(id: string) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (value: SshRuntimeChoice) => setComputerRuntime(id, value),
    onSuccess: () => client.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
  });
}

export function useCheckComputerRuntime(id: string) {
  const client = useQueryClient();
  const queryKey = queryKeys.computers.runtimeHealth(id);
  const check = useQuery({
    queryKey,
    enabled: false,
    retry: false,
    queryFn: async () => {
      const result = await checkComputerRuntime(id);
      void client.invalidateQueries({ queryKey: queryKeys.computers.runtimeDetails(id) });
      void client.invalidateQueries({ queryKey: queryKeys.computers.browserInstallation(id) });
      return result;
    },
  });
  return {
    data: check.isError ? undefined : check.data,
    submittedAt: check.dataUpdatedAt,
    isError: check.isError,
    isPending: check.isFetching,
    mutate: () => check.refetch({ cancelRefetch: false }),
    reset: () => client.resetQueries({ queryKey }),
  };
}

/** Has a Windows PC start by itself again, and says so in the last check. */
export function useTurnOnAutomaticStart(id: string) {
  const client = useQueryClient();
  return useMutation({
    mutationFn: async () => {
      const { automatic_start } = await turnOnAutomaticStart(id);
      // Anything else leaves the check as it was: a problem still to fix.
      if (!automatic_start) throw new Error('Windows did not turn it on');
      client.setQueryData<RuntimeHealth>(queryKeys.computers.runtimeHealth(id), (last) => last && { ...last, automatic_start });
    },
  });
}

export function useRuntimeDetails(id: string) {
  return useQuery({
    queryKey: queryKeys.computers.runtimeDetails(id),
    queryFn: () => getRuntimeDetails(id),
    staleTime: 0,
    retry: false,
  });
}

export function useRuntimePreview(id: string) {
  return useMutation({ mutationFn: (options: string[]) => previewRuntime(id, options) });
}

export function useRepairComputerRuntime(id: string) {
  return useRuntimeRestart(id, 'repair');
}

export function useUpgradingRuntime(id: string) {
  const phase = useComputer(id).data?.ssh?.runtime_upgrade;
  const starting = useIsMutating({ mutationKey: ['runtime', id, 'upgrade'] }) > 0;
  return starting || (!!phase && phase !== 'failed');
}

export function useUpgradeComputerRuntime(id: string) {
  const upgrade = useRuntimeRestart(id, 'upgrade');
  const active = useUpgradingRuntime(id);
  return { ...upgrade, isPending: upgrade.isPending || active };
}

function useRuntimeRestart(id: string, action: 'upgrade' | 'repair') {
  const restart = action === 'upgrade' ? upgradeComputerRuntime : repairComputerRuntime;
  const client = useQueryClient();
  return useMutation({
    mutationKey: ['runtime', id, action],
    mutationFn: (options: string[] | void) => action === 'upgrade' && options
      ? upgradeComputerRuntime(id, options) : restart(id),
    onSuccess: result => {
      void client.resetQueries({ queryKey: queryKeys.computers.runtimeHealth(id) });
      // A running upgrade is queued. Start polling even if the first list refresh fails.
      if (action === 'upgrade' && result.status === 'running') {
        client.setQueriesData<ComputersResponse>({ queryKey: queryKeys.computers.lists() }, data =>
          data && { ...data, computers: data.computers.map(computer =>
            computer.computer_id === id && computer.ssh
              ? { ...computer, ssh: { ...computer.ssh, runtime_upgrade: 'preparing' as const } }
              : computer) });
      } else {
        patchComputerStatusInCaches(client, id, result.status);
      }
    },
    onSettled: async () => {
      await Promise.all([
        client.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
        client.invalidateQueries({ queryKey: queryKeys.workspaces.lists() }),
        client.invalidateQueries({ queryKey: queryKeys.computers.runtimeDetails(id) }),
        client.invalidateQueries({ queryKey: queryKeys.computers.browserInstallation(id) }),
      ]);
    },
  });
}
