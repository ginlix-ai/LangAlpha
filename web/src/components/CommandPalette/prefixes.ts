import kindParts from 'virtual:packs/paletteKinds';
import { KeyOwners, mergeSlot } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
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
}

function mergeKinds(): Prefixed[] {
  const prefixes = new KeyOwners('palette prefixes');
  for (const prefix of Object.values(BASE_PREFIXES)) prefixes.claim(prefix, BASE_OWNER);
  const placed = kindParts.flatMap(({ pack, part }) =>
    part.kinds.map(({ kind, prefix, place }) => {
      // The field reads one character as a prefix.
      if (prefix.length !== 1) throw new Error(`palette prefixes: ${pack} gives "${kind}" the prefix "${prefix}", not one character`);
      prefixes.claim(prefix, pack);
      return { pack, place, entry: { kind, prefix } };
    }),
  );
  const base = Object.entries(BASE_PREFIXES).map(([kind, prefix]) => ({ kind, prefix }));
  return mergeSlot('palette kinds', base, placed, (entry) => entry.kind);
}

const KINDS_PREFIXED = mergeKinds();

/** Every kind this build's palette has, in the order their prefixes are listed. */
export const KINDS: readonly Kind[] = KINDS_PREFIXED.map(({ kind }) => kind);

export const PREFIXES: ReadonlyMap<Kind, string> = new Map(KINDS_PREFIXED.map(({ kind, prefix }) => [kind, prefix]));

export const isBaseKind = (kind: Kind): kind is BaseKind => Object.hasOwn(BASE_PREFIXES, kind);
