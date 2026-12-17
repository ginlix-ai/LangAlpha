import { useEffect, useRef } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { getBrowserInstallation, installComputerBrowser } from '../utils/api';

export function useBrowserInstallation(id: string, visible: boolean, refreshHealth: () => void) {
  const client = useQueryClient();
  const queryKey = queryKeys.computers.browserInstallation(id);
  const status = useQuery({
    queryKey,
    queryFn: () => getBrowserInstallation(id),
    staleTime: query => query.state.data === 'installing' ? 2000 : 0,
    enabled: query => visible || query.state.data === 'installing',
    refetchInterval: query => query.state.data === 'installing' && query.state.status !== 'error' ? 2000 : false,
    retry: 1,
  });
  const install = useMutation({
    mutationFn: () => installComputerBrowser(id),
    onMutate: () => client.cancelQueries({ queryKey }),
    onSuccess: state => client.setQueryData(queryKey, state),
    // A lost reply can still leave the machine downloading.
    onError: () => client.invalidateQueries({ queryKey }),
  });
  const state = install.isPending ? 'installing' : status.isError ? 'unavailable' : status.data;
  const previous = useRef(state);
  useEffect(() => {
    if (previous.current === 'installing' && state === 'ready') refreshHealth();
    previous.current = state;
  }, [state, refreshHealth]);
  return {
    state,
    busy: state === 'installing',
    failed: install.isError || (install.isSuccess && state === 'missing'),
    start: () => install.mutate(),
    recheck: () => status.refetch(),
  };
}
