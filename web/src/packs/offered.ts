import { mergeSlot, type Placed } from './merge';
import { BASE_OWNER } from './types';

/**
 * The packs whose features the app offers. Always one of a few interned
 * values, so a table built for one is built once and a hook's answer keeps
 * its identity across renders.
 */
export interface OfferedPacks {
  has(pack: string): boolean;
}

/** Every pack this build carries, which is every pack a slot lists. */
export const BUILD_PACKS: OfferedPacks = { has: () => true };

const interned = new Map<string, OfferedPacks>();

/**
 * The packs to offer when the server says it runs `server`: the build's that
 * it also runs. A server that has not said (an older one, a read still
 * pending or failed, a page with no features read) is taken to run all of
 * them, so nothing appears a beat late and an older server keeps working.
 */
export function offeredPacks(server: readonly string[] | null | undefined): OfferedPacks {
  if (!Array.isArray(server)) return BUILD_PACKS;
  const names = __PACKS__.filter((pack) => server.includes(pack));
  if (names.length === __PACKS__.length) return BUILD_PACKS;
  const key = names.join(',');
  let packs = interned.get(key);
  if (!packs) {
    packs = new Set(names);
    interned.set(key, packs);
  }
  return packs;
}

/** Whether what `owner` adds is offered: base's always, a pack's while the pack is. */
export function ownerOffered(owner: string | undefined, offered: OfferedPacks): boolean {
  return owner === undefined || owner === BASE_OWNER || offered.has(owner);
}

/** The slot entries of the packs offered, for a table with no order between packs. */
export function offeredParts<T extends { pack: string }>(parts: readonly T[], offered: OfferedPacks): T[] {
  return parts.filter(({ pack }) => offered.has(pack));
}

/** `entries` less those of an owner not offered, in the same order. */
export function offeredEntries<T>(entries: T[], ownerOf: (entry: T) => string | undefined, offered: OfferedPacks): T[] {
  return offered === BUILD_PACKS ? entries : entries.filter((entry) => ownerOffered(ownerOf(entry), offered));
}

/**
 * An ordered table merged once from every pack the build carries, and for
 * each offered set that table less the entries of packs not offered. Merging
 * again per set would throw in render where an entry is placed next to one
 * of a pack not offered; the filter keeps the build's order and cannot.
 */
export function offeredSlot<T>(
  table: string,
  base: readonly T[],
  placed: readonly Placed<T>[],
  keyOf: (entry: T) => string,
): (offered?: OfferedPacks) => T[] {
  const merged = mergeSlot(table, base, placed, keyOf);
  const owners = new Map(placed.map(({ pack, entry }) => [keyOf(entry), pack]));
  return perOffered((offered) => offeredEntries(merged, (entry) => owners.get(keyOf(entry)), offered));
}

/**
 * A table built from the packs offered, once per set. The build's own is
 * built at once, so a clash between packs still fails the first import.
 */
export function perOffered<T>(build: (offered: OfferedPacks) => T): (offered?: OfferedPacks) => T {
  const tables = new Map<OfferedPacks, T>([[BUILD_PACKS, build(BUILD_PACKS)]]);
  return (offered = BUILD_PACKS) => {
    let table = tables.get(offered);
    if (table === undefined) {
      table = build(offered);
      tables.set(offered, table);
    }
    return table;
  };
}
