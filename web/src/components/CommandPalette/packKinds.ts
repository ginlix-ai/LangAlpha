import paletteParts from 'virtual:packs/palette';
import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER, PackClash } from '@/packs/types';
import type { OfferedPacks } from '@/packs/offered';
import type { PaletteFound, PaletteKindEntry, PaletteRowReading } from '@/packs/slots/palette';
import { KINDS, isBaseKind } from './prefixes';
import type { Verbs } from './rows';
import type { Kind, PaletteItem } from './types';

/** The views of the palette that are not one kind alone. */
const VIEWS = ['all', 'thread', 'about', 'link'] as const;

export interface PackKind {
  kind: Kind;
  pack: string;
  entry: PaletteKindEntry;
}

/**
 * The packs' kinds, in the order their prefixes are listed. Each has both a
 * prefix (`paletteKinds`) and an entry (`palette`), or the build fails here.
 */
function mergeEntries(): PackKind[] {
  const owners = new KeyOwners('palette kinds');
  for (const kind of KINDS) if (isBaseKind(kind)) owners.claim(kind, BASE_OWNER);
  // The palette's other views, which a kind's name would be read as.
  for (const view of VIEWS) owners.claim(view, BASE_OWNER);
  const entries = new Map<string, { pack: string; entry: PaletteKindEntry }>();
  for (const { pack, part } of paletteParts) {
    for (const [kind, entry] of Object.entries(part.kinds)) {
      owners.claim(kind, pack);
      if (!KINDS.includes(kind)) throw new PackClash(`palette kinds: ${pack} draws "${kind}", which no pack gives a prefix`);
      entries.set(kind, { pack, entry });
    }
  }
  return KINDS.filter((kind) => !isBaseKind(kind)).map((kind) => {
    const drawn = entries.get(kind);
    if (!drawn) throw new PackClash(`palette kinds: "${kind}" has a prefix and nothing that draws it`);
    return { kind, ...drawn };
  });
}

export const PACK_KINDS: readonly PackKind[] = mergeEntries();

const BY_KIND = new Map(PACK_KINDS.map(({ kind, entry }) => [kind, entry]));

/** A pack's kind by name; undefined for a base kind or one no pack in this build adds. */
export const packKind = (kind: Kind): PaletteKindEntry | undefined => BY_KIND.get(kind);

const NONE: never[] = [];

/**
 * One hook that calls each of `hooks` in turn. The list is fixed for the
 * build, so every render calls the same hooks in the same order.
 */
function chainHooks<A, R>(hooks: readonly ((arg: A) => R)[]): (arg: A) => R[] {
  return hooks.reduce<(arg: A) => R[]>(
    (useBefore, useNext) =>
      function useChained(arg: A): R[] {
        const before = useBefore(arg);
        const next = useNext(arg);
        return [...before, next];
      },
    function useNone(): R[] {
      return NONE;
    },
  );
}

/** What a render of the palette asks every pack's kind for, before each reads which view it is shown in. */
export interface ViewAsk {
  query: string;
  /** The view on screen: a kind's own by its name, `all`, or another. */
  view: string;
  /** The view is within a workspace or a thread. */
  inPlace: boolean;
  verbs: Verbs;
  /** The packs the server runs: another pack's kind is asked nothing and finds nothing. */
  offered: OfferedPacks;
}

const FOUND_NOTHING: PaletteFound = { hits: [], recent: [], loading: false, waits: false };

/** What each pack's kind found, in `PACK_KINDS` order. */
export const usePackFinds: (ask: ViewAsk) => PaletteFound[] = chainHooks(
  PACK_KINDS.map(({ kind, pack, entry }) =>
    function useKindFind({ query, view, inPlace, verbs, offered }: ViewAsk): PaletteFound {
      const on = offered.has(pack);
      const found = entry.useFind({ query, verbs, view: !on ? null : view === kind ? 'alone' : view === 'all' && !inPlace ? 'all' : null });
      return on ? found : FOUND_NOTHING;
    },
  ),
);

type Reader = (item: PaletteItem) => PaletteRowReading;
const noReading: Reader = () => ({});
const useNoReadings = (): Reader => noReading;

/** Each pack's kind's readings of the rows on screen, in `PACK_KINDS` order. */
export const usePackReadings: (rows: readonly PaletteItem[]) => Reader[] = chainHooks(
  PACK_KINDS.map(({ entry }) => entry.useReadings ?? useNoReadings),
);
