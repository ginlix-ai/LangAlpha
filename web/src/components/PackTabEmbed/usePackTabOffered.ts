import { useSettledServerPacks } from '@/hooks/useServerPacks';
import type { PackTabAsks } from '@/packs/wire';
import { useEmbedParts } from './loadEmbed';
import type { PackTabEmbedKind } from './PackTabEmbed';

/**
 * Whether this build and the server offer what an ask of `kind` shows: the
 * kind's pack, and the source the ask reads, if any. `undefined` until the
 * server has said which packs it runs and the kinds have loaded. A page asks
 * this before drawing a section of its own around the tab, and leaves the
 * section out on `false`. Kinds that failed to load say nothing about what is
 * offered, so that is `true`: the section stays, and the tab in it says so.
 * It loads what the tab itself would, so asking first costs the page nothing
 * more.
 */
export function usePackTabOffered<K extends PackTabEmbedKind>(kind: K, ask: PackTabAsks[K]): boolean | undefined {
  const offered = useSettledServerPacks();
  const parts = useEmbedParts();
  if (parts === 'failed') return true;
  return parts && offered ? parts.packTabOffered(kind, ask, offered) : undefined;
}
