import { useCallback, useContext, useSyncExternalStore } from 'react';
import { QueryClientContext } from '@tanstack/react-query';
import type { FeaturesResponse } from '@/api/features';
import { queryKeys } from '@/lib/queryKeys';
import { offeredPacks, type OfferedPacks } from '@/packs/offered';

const NOTHING_TO_WATCH = () => () => {};

/**
 * The packs whose features to offer: the build's packs the server also runs,
 * from the features read (`featuresQuery`). It reads what the app shell
 * already fetched and never asks itself, so a page with no features read
 * (signed out, a share) and a read that is pending, failed or from a server
 * older than the field all get the build's packs.
 */
export function useServerPacks(): OfferedPacks {
  const client = useContext(QueryClientContext);
  const subscribe = useCallback(
    (onChange: () => void) => (client ? client.getQueryCache().subscribe(onChange) : NOTHING_TO_WATCH()),
    [client],
  );
  const packs = useSyncExternalStore(subscribe, () => client?.getQueryData<FeaturesResponse>(queryKeys.features.list())?.packs);
  return offeredPacks(packs);
}
