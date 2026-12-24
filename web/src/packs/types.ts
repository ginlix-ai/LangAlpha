/**
 * Where a pack's entry goes in an ordered base table: first, last, or next to
 * the entry with that key, which base or an earlier pack holds.
 */
export type Anchor = 'start' | 'end' | { before: string } | { after: string };

/** One selected pack's part for a slot, as `virtual:packs/<slot>` lists them, in `VITE_PACKS` order. */
export interface PackEntry<T> {
  pack: string;
  part: T;
}

/** The owner a clash names for an entry base holds. */
export const BASE_OWNER = 'base';

/** Two owners claim one key in a table, or a pack places an entry next to one nobody holds. */
export class PackClash extends Error {
  override name = 'PackClash';
}
