import { useEffect } from 'react';
import { useQuery, type QueryClient } from '@tanstack/react-query';
import { api, ApiError } from '@/api/client';
import { desktop, type FinderStatus } from './desktop';
import { queryKeys } from './queryKeys';

const scope = (account: string | null) => ({
  account,
  origin: new URL(api.defaults.baseURL || '/', window.location.href).origin,
});

function endpoint(computer: string, fingerprint: string) {
  return `/api/v1/computers/${encodeURIComponent(computer)}/ssh/finder?fingerprint=${encodeURIComponent(fingerprint)}`;
}

// The short-lived token goes directly to the native host, never the query cache.
async function connect(account: string, computer: string, fingerprint: string, signal?: AbortSignal) {
  const { data } = await api.post<{ token: string; expires: number }>(
    endpoint(computer, fingerprint), undefined, { signal },
  );
  if (signal?.aborted) return null;
  const result = await desktop?.finder?.({
    ...scope(account), action: 'connect', computer, fingerprint, token: data.token, expires: data.expires,
  });
  if (!result) throw new Error('Finder connection changed');
  return result;
}

export async function changeFinder(account: string, computer: string, action: 'enable' | 'open' | 'disable', state: FinderStatus) {
  const who = scope(account);
  if (action === 'enable') {
    const approved = await desktop?.finder?.({ ...who, action: 'authorize', computer });
    if (approved) await connect(account, computer, approved.fingerprint);
  } else if (action === 'open') {
    await desktop?.finder?.({ ...who, action: 'open' });
  } else if (state.state !== 'off') {
    await desktop?.finder?.({ ...who, action: 'disconnect' });
    // Local removal is complete. Only the server can confirm revocation.
    await api.delete(endpoint(state.computer, state.fingerprint));
  }
}

async function sync(account: string, signal: AbortSignal, client: QueryClient) {
  const who = scope(account);
  const current = await desktop?.finder?.({ ...who, action: 'account' });
  if (!current || current.state === 'off' || signal.aborted) return current ?? null;
  try {
    if (current.expires * 1000 > Date.now() + 5 * 60_000) {
      return (await desktop?.finder?.({ ...who, action: 'refresh' })) ?? null;
    }
    return await connect(account, current.computer, current.fingerprint, signal);
  } catch (error) {
    if (error instanceof ApiError && !error.edgeBlocked && [403, 409, 410].includes(error.response?.status ?? 0)) {
      return (await desktop?.finder?.({ ...who, action: 'disconnect' })) ?? null;
    }
    // The host confirmed the binding even if the first renewal failed.
    // Keep its controls available while the query reports the error.
    if (!signal.aborted) client.setQueryData(queryKeys.desktop.finder(account), current);
    throw error;
  }
}

export function useFinderSync(initialized: boolean, account: string | null) {
  const available = !!desktop?.finder && desktop.platform === 'darwin';
  // A sign-out also has to unmount offline, when a query would be paused.
  useEffect(() => {
    if (available && initialized && !account) {
      void desktop?.finder?.({ ...scope(null), action: 'account' }).catch(() => {});
    }
  }, [available, initialized, account]);

  return useQuery({
    queryKey: queryKeys.desktop.finder(account),
    queryFn: ({ signal, client }) => account ? sync(account, signal, client) : null,
    enabled: available && initialized && !!account,
    networkMode: 'always',
    staleTime: 15_000,
    refetchInterval: 60_000,
    refetchIntervalInBackground: true,
    retry: false,
  });
}
