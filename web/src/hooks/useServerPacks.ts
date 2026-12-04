import { useCallback, useContext, useSyncExternalStore } from 'react';
import { QueryClientContext, hashKey, type QueryClient } from '@tanstack/react-query';
import type { FeaturesResponse } from '@/api/features';
import { featuresQuery } from '@/hooks/useFeatures';
import { queryKeys } from '@/lib/queryKeys';
import { BUILD_PACKS, offeredPacks, type OfferedPacks } from '@/packs/offered';

const NOTHING_TO_WATCH = () => () => {};
const FEATURES_KEY = queryKeys.features.list();
const FEATURES_HASH = hashKey(FEATURES_KEY);

/**
 * Wakes the caller for the features read alone: about forty components read
 * the packs, several once per row, and every other query's traffic would
 * otherwise re-read each of them.
 */
function useFeaturesRead<T>(read: (client: QueryClient | undefined) => T): T {
  const client = useContext(QueryClientContext);
  const subscribe = useCallback(
    (onChange: () => void) =>
      client
        ? client.getQueryCache().subscribe((event) => {
            if (event.query.queryHash === FEATURES_HASH) onChange();
          })
        : NOTHING_TO_WATCH(),
    [client],
  );
  return useSyncExternalStore(subscribe, () => read(client));
}

function offeredNow(client: QueryClient | undefined): OfferedPacks {
  return offeredPacks(client?.getQueryData<FeaturesResponse>(FEATURES_KEY)?.packs);
}

/**
 * The packs whose features to offer: the build's packs the server also runs,
 * from the features read (`featuresQuery`). It reads what the app shell
 * already fetched and never asks itself, so a page with no features read
 * (signed out, a share) and a read that is pending, failed or from a server
 * older than the field all get the build's packs.
 */
export function useServerPacks(): OfferedPacks {
  return useFeaturesRead(offeredNow);
}

function settledNow(client: QueryClient | undefined): OfferedPacks | undefined {
  if (!client) return BUILD_PACKS;
  const state = client.getQueryState<FeaturesResponse>(FEATURES_KEY);
  if (state?.data !== undefined) return offeredPacks(state.data.packs);
  return state?.status === 'error' ? BUILD_PACKS : undefined;
}

/**
 * The same answer, but `undefined` until the features read has answered or
 * failed. For what asks the server for a pack's data on its own, which must
 * not ask a server that turns out not to run the pack: the pending answer
 * offers the build's packs, and a request sent then is not taken back. Where
 * no features read is ever made it stays `undefined`.
 */
export function useSettledServerPacks(): OfferedPacks | undefined {
  return useFeaturesRead(settledNow);
}

/**
 * `useSettledServerPacks` for a handler that can wait: the features read the
 * shell made, or one made now, and the build's packs where it fails.
 */
export async function settledServerPacks(client: QueryClient): Promise<OfferedPacks> {
  try {
    return offeredPacks((await client.ensureQueryData(featuresQuery)).packs);
  } catch {
    return BUILD_PACKS;
  }
}

function servedNow(client: QueryClient | undefined): OfferedPacks | undefined {
  if (client?.getQueryState(FEATURES_KEY) === undefined) return BUILD_PACKS;
  return settledNow(client);
}

/**
 * For what draws stored data and asks the server for more of it (a filing's
 * document, earlier bars, an order's ledger row). Inside the app it is the
 * settled answer, so a server without the pack is never asked. A page that
 * makes no features read, such as a shared thread, has none to wait for and
 * gets the build's packs, as everything offered there does.
 */
export function useServedPacks(): OfferedPacks | undefined {
  return useFeaturesRead(servedNow);
}
