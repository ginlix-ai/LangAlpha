import type { ComponentType, ReactNode } from 'react';
import type { Verbs } from '@/components/CommandPalette/rows';
import type { Hit } from '@/components/CommandPalette/search';
import type { PackPreviewTarget, PaletteItem } from '@/components/CommandPalette/types';

type Words = Verbs['t'];

/** What one render of the palette asks a pack's kind for. */
export interface PaletteFindAsk {
  /** What is typed in the field, past its prefix. */
  query: string;
  /**
   * The view that shows this kind's matches: the view of everything outside
   * any place (`all`), the kind's own (`alone`), or none (null), where the
   * hook still runs, as hooks must, but need ask for nothing.
   */
  view: 'all' | 'alone' | null;
  verbs: Verbs;
}

/** What a pack's kind found for one render of the palette. */
export interface PaletteFound {
  /**
   * What the query matches, best first, as many as the view shows. A rank
   * below zero marks the match the query names exactly: it may lead the view
   * of everything, and its group then follows the server's.
   */
  hits: Hit[];
  /**
   * What the kind lists before a word is typed, newest first, as many as the
   * view shows, with when each was last used (Unix ms): in the view of
   * everything they join the recent threads by that time.
   */
  recent: { item: PaletteItem; at: number }[];
  /** Matches are on their way: no view says there are none. */
  loading: boolean;
  /** A match may still land above the first row, so Enter waits for it. */
  waits: boolean;
}

/** How the palette names a kind. */
export interface PaletteKindWords {
  /** In the field's chip and its name for a screen reader. */
  kind: string;
  /** Beside its prefix under an empty field. */
  prefix: string;
  /** The field's placeholder in its own view. */
  placeholder: string;
  /** Its group's header. */
  group: string;
  /** Said in its own view with nothing typed and nothing recent; null for nothing. */
  hint: string | null;
}

/** What a row of the kind shows beyond its item: a title while it has none of its own, and a reading at its end. */
export interface PaletteRowReading {
  title?: string;
  trailing?: ReactNode;
}

/**
 * The view of one term of the kind and the threads and conversations that
 * name it, which a row of the kind opens as a `TermLens`.
 */
export interface PaletteAbout {
  /** The row the view leads with, which offers no way back into it. */
  row(term: string, verbs: Verbs): PaletteItem;
  words(term: string, t: Words): {
    /** The head row's group. */
    head: string;
    /** The group of threads that name it. */
    threads: string;
    placeholder: string;
  };
}

/** One kind of result a pack adds to the command palette. */
export interface PaletteKindEntry {
  words(t: Words): PaletteKindWords;
  /** Called on every render of the palette, as hooks are. */
  useFind(ask: PaletteFindAsk): PaletteFound;
  /** Drawn in the icon's column of a row of the kind, in place of its icon. */
  Mark?: ComponentType<{ item: PaletteItem; className: string }>;
  /**
   * Live readings for the rows on screen (`rows`, the whole list; the kind
   * reads its own by `of`), called on every render of the results, as hooks are.
   */
  useReadings?(rows: readonly PaletteItem[]): (item: PaletteItem) => PaletteRowReading;
  /** The preview pane, for a row whose preview is `{ kind: 'pack', of: <this kind> }`. */
  Preview?: ComponentType<{ target: PackPreviewTarget }>;
  about?: PaletteAbout;
}

/**
 * What a pack adds to the command palette, from
 * `src/packs/<name>/slots/palette.ts(x)`: each kind's entry, by the kind's
 * name in the pack's `paletteKinds` part, which gives its prefix and place.
 */
export interface PalettePart {
  kinds: Readonly<Record<string, PaletteKindEntry>>;
}
