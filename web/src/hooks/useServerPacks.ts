import { useCallback, useContext, useEffect, useSyncExternalStore } from 'react';
import { QueryClientContext, hashKey, queryOptions, type QueryClient } from '@tanstack/react-query';
import { getPublicPacks, type FeaturesResponse, type PublicPacksResponse } from '@/api/features';
import { featuresQuery } from '@/hooks/useFeatures';
import { queryKeys } from '@/lib/queryKeys';
import { BUILD_PACKS, offeredPacks, type OfferedPacks } from '@/packs/offered';

const NOTHING_TO_WATCH = () => () => {};
const FEATURES_KEY = queryKeys.features.list();
const FEATURES_HASH = hashKey(FEATURES_KEY);
const PUBLIC_PACKS_KEY = queryKeys.packs.public();
const FEATURES_ONLY: ReadonlySet<string> = new Set([FEATURES_HASH]);
const FEATURES_AND_PUBLIC: ReadonlySet<string> = new Set([FEATURES_HASH, hashKey(PUBLIC_PACKS_KEY)]);

/**
 * Wakes the caller for the features read alone (or the reads `watched`
 * names): about forty components read the packs, several once per row, and
 * every other query's traffic would otherwise re-read each of them.
 */
function useFeaturesRead<T>(read: (client: QueryClient | undefined) => T, watched = FEATURES_ONLY): T {
  const client = useContext(QueryClientContext);
  const subscribe = useCallback(
    (onChange: () => void) =>
      client
        ? client.getQueryCache().subscribe((event) => {
            if (watched.has(event.query.queryHash)) onChange();
          })
        : NOTHING_TO_WATCH(),
    [client, watched],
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

/**
 * The packs the server runs, read without a session (`GET /api/v1/public/packs`).
 * Fixed for the life of the server process, so kept for the life of the
 * cache: never stale, never collected, never retried. It fails at once
 * offline (`networkMode: 'always'`) and within `PUBLIC_PACKS_TIMEOUT_MS`
 * when hung, so any failure, a blip as much as a server older than the
 * endpoint, ends in the build's packs rather than a wait. It is asked again
 * only after the cache is cleared (a sign-out), or where the features read
 * that stood in for it is collected.
 */
export const publicPacksQuery = queryOptions({
  queryKey: PUBLIC_PACKS_KEY,
  queryFn: () => getPublicPacks(),
  staleTime: Infinity,
  gcTime: Infinity,
  retry: false,
  networkMode: 'always',
});

function publicNow(client: QueryClient | undefined): OfferedPacks | undefined {
  if (!client) return BUILD_PACKS;
  const features = client.getQueryData<FeaturesResponse>(FEATURES_KEY);
  if (features !== undefined) return offeredPacks(features.packs);
  const state = client.getQueryState<PublicPacksResponse>(PUBLIC_PACKS_KEY);
  if (state?.data !== undefined) return offeredPacks(state.data.packs);
  return state?.status === 'error' ? BUILD_PACKS : undefined;
}

/**
 * The last settled answer per query client (per tab), so a read that leaves
 * the cache (a features read collected, `queryClient.clear()` on sign-out)
 * never takes a page back to pending while it is asked again: the server's
 * packs do not change within its process.
 */
const lastSettled = new WeakMap<QueryClient, OfferedPacks>();

/**
 * Whether the public read is out now. A read the cache dropped before it
 * answered (a clear while signing out, or as a signed-out start finds no
 * session) is not out, so it is asked again rather than waited on forever.
 */
function publicReadOut(client: QueryClient | undefined): boolean {
  const status = client?.getQueryState(PUBLIC_PACKS_KEY)?.fetchStatus;
  return status !== undefined && status !== 'idle';
}

/**
 * The packs to offer where a page may be signed out (the sign-in page, a
 * pack's public page): the features read's answer when one is cached, else
 * the server's public list of its packs, which this asks for. `undefined`
 * only until the tab's first answer, so nothing of a pack shows and then
 * vanishes; once answered, the last answer stands until a new one replaces
 * it. Any failure of the public read offers the build's packs, so what a pack
 * adds there must still fail gracefully against a server without the pack.
 * `needed` is false where no pack fills the place, and then nothing is asked.
 */
export function usePublicServerPacks(needed: boolean): OfferedPacks | undefined {
  const client = useContext(QueryClientContext);
  const now = useFeaturesRead(publicNow, FEATURES_AND_PUBLIC);
  const out = useFeaturesRead(publicReadOut, FEATURES_AND_PUBLIC);
  const ask = needed && now === undefined && !out && client !== undefined;
  useEffect(() => {
    if (client && now !== undefined) lastSettled.set(client, now);
  }, [client, now]);
  useEffect(() => {
    if (ask) void client.prefetchQuery(publicPacksQuery);
  }, [ask, client]);
  return now ?? (client ? lastSettled.get(client) : undefined);
}
