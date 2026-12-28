import filePanelParts from 'virtual:packs/filePanel';
import { KeyOwners } from '@/packs/merge';
import { BUILD_PACKS, type OfferedPacks } from '@/packs/offered';
import type { PackTabSource } from '@/packs/slots/filePanel';
import type { PackTabFeeds } from '@/packs/wire';

type Kind = keyof PackTabFeeds;
type Sources = ReadonlyMap<string, ReadonlyMap<string, { pack: string; source: PackTabSource }>>;
let merged: Sources | undefined;

/**
 * Every pack's sources by the tab kind they serve, then by name, merged on
 * first read: a kind that reads them is itself in a file panel part, so a merge
 * at this module's load would read the parts while they are still loading. The
 * tab kinds' table reads it at its own load (`packTabs.ts`), which is where a
 * clash fails.
 */
export function tabSources(): Sources {
  if (merged) return merged;
  const owners = new Map<string, KeyOwners>();
  const sources = new Map<string, Map<string, { pack: string; source: PackTabSource }>>();
  for (const { pack, part } of filePanelParts) {
    for (const source of part.sources ?? []) {
      const { kind, name } = source;
      if (!owners.has(kind)) {
        owners.set(kind, new KeyOwners(`file panel sources for "${kind}"`));
        sources.set(kind, new Map());
      }
      owners.get(kind)!.claim(name, pack);
      sources.get(kind)!.set(name, { pack, source });
    }
  }
  return (merged = sources);
}

/** What a tab asks a source for: the source's name, and the source's own name for the thing. */
export interface TabFeedAsk {
  source: string;
  ref: string;
}

/** No offered pack serves the source an ask names. */
export class TabSourceMissing extends Error {
  override name = 'TabSourceMissing';
  constructor(readonly source: string) {
    super(`No source "${source}"`);
  }
}

/**
 * The source has nothing under a ref. A source throws it from `load` with
 * words for the reader, or without for the tab's own; asking again would only
 * find nothing again.
 */
export class TabFeedNotFound extends Error {
  override name = 'TabFeedNotFound';
  constructor(readonly ref: string, readonly words?: string) {
    super(words ?? `Nothing under "${ref}"`);
  }
}

/** The source that serves `kind` under `name`, while its pack is offered. */
export function tabSource<K extends Kind>(kind: K, name: string, offered: OfferedPacks = BUILD_PACKS): PackTabSource<K> | undefined {
  const found = tabSources().get(kind)?.get(name);
  return found && offered.has(found.pack) ? (found.source as PackTabSource<K>) : undefined;
}

/**
 * What an ask names, from the source that serves it, unchecked: the pack whose
 * kind reads it knows its shape. Rejects with `TabSourceMissing` where no
 * offered pack serves the source, and with the source's own `TabFeedNotFound`
 * where it has nothing under the ref.
 */
export async function loadTabFeed<K extends Kind>(
  kind: K, ask: TabFeedAsk,
  { offered, ...opts }: { offered?: OfferedPacks; workspaceId?: string; signal?: AbortSignal } = {},
): Promise<PackTabFeeds[K]> {
  const source = tabSource(kind, ask.source, offered);
  if (!source) throw new TabSourceMissing(ask.source);
  return source.load(ask.ref, opts);
}
