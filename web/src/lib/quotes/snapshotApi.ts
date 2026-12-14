import { api } from '@/api/client';
import { INDEX_SYMBOLS } from '@/lib/indices';
import { normalizeIndexKey } from '@/lib/marketUtils';
import type { SnapshotBatchResponse, SnapshotData } from '@/types/market';

export type SnapshotEntry = SnapshotData;
export type SnapshotResponse = SnapshotBatchResponse;

/** One batch read, throwing on failure; the symbols go as given. */
export async function fetchSnapshotBatch(kind: 'stocks' | 'indexes', symbols: readonly string[]): Promise<SnapshotResponse> {
  if (!symbols.length) return {};
  const { data } = await api.get(`/api/v1/market-data/snapshots/${kind}`, { params: { symbols: symbols.join(',') } });
  return data || {};
}

/**
 * GET /api/v1/market-data/snapshots/indexes?symbols=GSPC,IXIC,...
 * Batch snapshot for index symbols (caret-stripped, uppercased).
 */
export async function getSnapshotIndexes(symbols: readonly string[] = INDEX_SYMBOLS): Promise<SnapshotResponse> {
  try {
    return await fetchSnapshotBatch('indexes', symbols.map((s) => normalizeIndexKey(s)));
  } catch (e: unknown) {
    const err = e as { message?: string };
    console.error('[API] getSnapshotIndexes failed:', err?.message);
    return {};
  }
}
