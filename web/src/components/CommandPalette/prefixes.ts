import kindParts from 'virtual:packs/paletteKinds';
import { KeyOwners, mergeSlot } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
import { ownerOffered, type OfferedPacks } from '@/packs/offered';
import type { BaseKind, Kind } from './types';

/*
 * The character that asks for each kind alone, typed as the field's first.
 * A module of its own so the palette's provider, in the entry chunk, can
 * open at a kind without importing the palette; a pack's kinds join through
 * `paletteKinds`, which is data for that reason.
 */

const BASE_PREFIXES = {
  files: '/',
  threads: '#',
  turns: '"',
  workspaces: '@',
  actions: '>',
} as const satisfies Record<BaseKind, string>;

interface Prefixed {
  kind: Kind;
  prefix: string;
  /** The pack that adds the kind; base's own have none. */
  pack?: string;
}

function mergeKinds(): Prefixed[] {
  const prefixes = new KeyOwners('palette prefixes');
  for (const prefix of Object.values(BASE_PREFIXES)) prefixes.claim(prefix, BASE_OWNER);
  const placed = kindParts.flatMap(({ pack, part }) =>
    part.kinds.map(({ kind, prefix, place }) => {
      // The field reads one character as a prefix.
      if (prefix.length !== 1) throw new Error(`palette prefixes: ${pack} gives "${kind}" the prefix "${prefix}", not one character`);
      prefixes.claim(prefix, pack);
      return { pack, place, entry: { kind, prefix, pack } };
    }),
  );
  const base = Object.entries(BASE_PREFIXES).map(([kind, prefix]) => ({ kind, prefix }));
  return mergeSlot<Prefixed>('palette kinds', base, placed, (entry) => entry.kind);
}

const KINDS_PREFIXED = mergeKinds();

/** Every kind this build's palette has, in the order their prefixes are listed. */
export const KINDS: readonly Kind[] = KINDS_PREFIXED.map(({ kind }) => kind);

export const PREFIXES: ReadonlyMap<Kind, string> = new Map(KINDS_PREFIXED.map(({ kind, prefix }) => [kind, prefix]));

export const isBaseKind = (kind: Kind): kind is BaseKind => Object.hasOwn(BASE_PREFIXES, kind);

const KIND_OWNERS = new Map(KINDS_PREFIXED.map(({ kind, pack }) => [kind, pack]));

/** Whether the palette offers `kind`: base's always, a pack's while the server runs it. */
export const kindOffered = (kind: Kind, offered: OfferedPacks): boolean => ownerOffered(KIND_OWNERS.get(kind), offered);

/** The kind a typed character opens, among those offered; another pack's prefix is text. */
export function kindOfPrefix(char: string | undefined, offered: OfferedPacks): Kind | undefined {
  const kind = KINDS_PREFIXED.find(({ prefix }) => prefix === char)?.kind;
  return kind !== undefined && kindOffered(kind, offered) ? kind : undefined;
}
