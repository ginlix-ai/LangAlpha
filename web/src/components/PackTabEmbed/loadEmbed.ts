import { useEffect, useSyncExternalStore } from 'react';
import { withCopy } from '@/i18n';
import { importAgain } from '@/lib/importAgain';
import { isStaleBuildError, reportStaleBuild } from '@/lib/staleBuild';
import { createValueStore } from '@/lib/valueStore';

export type EmbedParts = typeof import('./embedParts');

/**
 * The bodies of the packs' tabs, the kinds' table and the copy they read: read
 * once for every embed on the page, never with the page itself, and again by
 * the next ask after a failure. The file panel's copy is what a body reads
 * there; the packs add what theirs reads.
 */
const loadEmbed = withCopy(importAgain(() => import('./embedParts')), ['filePanel', ...__PACK_COPY_TAB_EMBED__]);

/** One answer for the page, so a read that works after a failure mends every embed on it. */
const store = createValueStore<EmbedParts | 'failed' | null>(null);

function ask(): void {
  loadEmbed().then((parts) => store.set(parts), (error: unknown) => {
    store.set('failed');
    if (isStaleBuildError(error)) reportStaleBuild('pack-tab');
    else console.error('[pack tab] its code did not load', error);
  });
}

/** The parts once they are in, `'failed'` where the last read of them did, null before either. */
export function useEmbedParts(): EmbedParts | 'failed' | null {
  const parts = useSyncExternalStore(store.subscribe, store.get);
  // Asked by whoever mounts without them; a failure stands until a later ask is answered.
  useEffect(() => {
    if (store.get() === null || store.get() === 'failed') ask();
  }, []);
  return parts;
}
