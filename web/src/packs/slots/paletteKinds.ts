import type { Anchor } from '../types';

/** A kind of result a pack adds to the command palette, as far as opening the palette needs to know it. */
export interface PackPaletteKind {
  /**
   * Its name: what `useCommandPalette().open({ kind })` asks for, and the key
   * of its entry in the pack's `palette` part.
   */
  kind: string;
  /** The one character that, typed first, asks for this kind alone. */
  prefix: string;
  /**
   * Among the kinds, as the prefixes are listed under an empty field: next to
   * a base kind (`files`, `threads`, `turns`, `workspaces`, `actions`) or an
   * earlier pack's.
   */
  place: Anchor;
}

/**
 * The kinds a pack adds to the command palette, from
 * `src/packs/<name>/slots/paletteKinds.ts`. Apart from `palette`, since the
 * palette's host sits in the entry chunk and opens the palette at a kind by
 * its prefix: this part is data, and what finds, draws and previews a kind's
 * rows stays in the palette's own chunk.
 */
export interface PaletteKindsPart {
  kinds: readonly PackPaletteKind[];
}
