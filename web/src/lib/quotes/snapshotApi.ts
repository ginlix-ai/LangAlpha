import { api } from '@/api/client';
import type { SnapshotBatchResponse } from '@/types/market';

/**
 * A read with no answer by now fails, and so is asked again. Left open (a
 * connection that died without closing), it would hold every later refresh of
 * its symbols, and nothing would say their prices had stopped.
 */
const SNAPSHOT_TIMEOUT_MS = 30_000;

/** One batch read, throwing on failure; the symbols go as given. */
export async function fetchSnapshotBatch(kind: 'stocks' | 'indexes', symbols: readonly string[]): Promise<SnapshotBatchResponse> {
  if (!symbols.length) return {};
  const { data } = await api.get(`/api/v1/market-data/snapshots/${kind}`, {
    params: { symbols: symbols.join(',') },
    timeout: SNAPSHOT_TIMEOUT_MS,
  });
  return data || {};
}
