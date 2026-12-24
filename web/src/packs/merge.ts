import { reportCaughtError } from '@/lib/sentry';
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

/**
 * Each pack's entries of a table base keeps none of, keyed `<pack>.<name>`.
 * A key outside the declaring pack's own names is a `PackClash`, so a pack can
 * take neither a name base reads nor another pack's, and so is a `<name>`
 * that `name` refuses, where something else (the server) only takes some.
 * These tables load with the app shell, where a throw would blank the whole
 * app for one pack's slip, so a production build drops that entry and reports
 * it; a development build or a test throws, as `mergeFields` does.
 */
export function mergeNamespaced<T>(
  table: string,
  packs: readonly { pack: string; entries: Readonly<Record<string, T>> | undefined }[],
  name?: RegExp,
): Readonly<Record<string, T>> {
  const own = packs.map(({ pack, entries }) => {
    const kept: Record<string, T> = {};
    for (const [key, entry] of Object.entries(entries ?? {})) {
      const ours = key.startsWith(`${pack}.`) && key.length > pack.length + 1;
      if (ours && (!name || name.test(key.slice(pack.length + 1)))) {
        kept[key] = entry;
        continue;
      }
      const clash = new PackClash(ours
        ? `${table}: ${pack} declares "${key}", whose name does not match ${name}`
        : `${table}: ${pack} declares "${key}", which is not one of its own "${pack}.<name>" keys`);
      if (import.meta.env.DEV) throw clash;
      console.error(clash);
      reportCaughtError(clash, { pack, pack_table: table });
    }
    return { pack, entries: kept };
  });
  return mergeLookup(table, {}, own);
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

const reported = new Set<string>();

/**
 * The fields each owner returned for one record, in one object. A field two
 * owners both return is a `PackClash`; one owner may return a field twice
 * (two of its readers), the later winning as in a spread. These run while a
 * stream is read or a message sent, where a throw would lose the record, so a
 * production build keeps the first owner's value and reports the clash once;
 * a development build or a test throws, so the clash is seen before it ships.
 */
export function mergeFields<T extends object>(
  table: string,
  returned: Iterable<readonly [owner: string, fields: object | null | undefined]>,
): T {
  const owners = new Map<string, string>();
  const merged: Record<string, unknown> = {};
  for (const [owner, fields] of returned) {
    if (!fields) continue;
    for (const [key, value] of Object.entries(fields)) {
      const prior = owners.get(key);
      if (prior !== undefined && prior !== owner) {
        const clash = new PackClash(`${table}: "${key}" is returned by ${prior} and by ${owner}`);
        if (import.meta.env.DEV) throw clash;
        if (!reported.has(clash.message)) {
          reported.add(clash.message);
          console.error(clash);
        }
        continue;
      }
      owners.set(key, owner);
      merged[key] = value;
    }
  }
  return merged as T;
}
