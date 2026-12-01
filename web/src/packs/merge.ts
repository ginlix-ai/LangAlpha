import { BASE_OWNER, PackClash, type Anchor } from './types';

/** A pack's entry for an ordered table, with where it goes. */
export interface Placed<T> {
  pack: string;
  place: Anchor;
  entry: T;
}

/**
 * Who holds each key of one table. A table without an order (a lookup by
 * name) only needs this; `mergeSlot` uses it for the ordered ones.
 */
export class KeyOwners {
  readonly #owners = new Map<string, string>();

  constructor(readonly table: string) {}

  claim(key: string, owner: string): void {
    const prior = this.#owners.get(key);
    if (prior !== undefined) {
      throw new PackClash(`${this.table}: "${key}" is claimed by ${prior} and by ${owner}`);
    }
    this.#owners.set(key, owner);
  }

  has(key: string): boolean {
    return this.#owners.has(key);
  }
}

/**
 * Base's entries of a table looked up by key and each pack's, in one record.
 * Throws on a key two owners claim, at module init as `mergeSlot` does.
 */
export function mergeLookup<T>(
  table: string,
  base: Readonly<Record<string, T>>,
  packs: readonly { pack: string; entries: Readonly<Record<string, T>> | undefined }[],
): Readonly<Record<string, T>> {
  const owners = new KeyOwners(table);
  const merged: Record<string, T> = {};
  for (const [owner, entries] of [[BASE_OWNER, base] as const, ...packs.map(({ pack, entries }) => [pack, entries ?? {}] as const)]) {
    for (const [key, entry] of Object.entries(entries)) {
      owners.claim(key, owner);
      merged[key] = entry;
    }
  }
  return merged;
}

function indexFor(keys: readonly string[], place: Anchor, table: string, key: string, pack: string): number {
  if (place === 'start') return 0;
  if (place === 'end') return keys.length;
  const next = 'before' in place ? place.before : place.after;
  const at = keys.indexOf(next);
  if (at < 0) throw new PackClash(`${table}: ${pack} places "${key}" next to "${next}", which nothing holds`);
  return 'before' in place ? at : at + 1;
}

/**
 * Base's entries in their order with each pack's inserted where it says, in
 * the order the packs list them, so a pack can place an entry next to one it
 * or an earlier pack added. Throws on a key two owners claim and on an anchor
 * that names nothing, which a registry does at module init so a clash fails
 * the first import rather than drawing half a table.
 */
export function mergeSlot<T>(
  table: string,
  base: readonly T[],
  placed: readonly Placed<T>[],
  keyOf: (entry: T) => string,
): T[] {
  const owners = new KeyOwners(table);
  const keys: string[] = [];
  const entries: T[] = [];
  for (const entry of base) {
    const key = keyOf(entry);
    owners.claim(key, BASE_OWNER);
    keys.push(key);
    entries.push(entry);
  }
  for (const { pack, place, entry } of placed) {
    const key = keyOf(entry);
    owners.claim(key, pack);
    const at = indexFor(keys, place, table, key, pack);
    keys.splice(at, 0, key);
    entries.splice(at, 0, entry);
  }
  return entries;
}
