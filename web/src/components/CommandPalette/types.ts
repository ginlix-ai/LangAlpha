import type { ComponentType } from 'react';

type Icon = ComponentType<{ className?: string; 'aria-hidden'?: boolean }>;

/**
 * A kind of result every build's palette can show alone, asked for by a
 * prefix typed first (`/` files, `#` thread titles, `"` what was said, `@`
 * workspaces, `>` the app's own commands) or opened from its group.
 */
export type BaseKind = 'files' | 'threads' | 'turns' | 'workspaces' | 'actions';

/** A base kind, or one a pack adds through `virtual:packs/paletteKinds` and `virtual:packs/palette`. */
export type Kind = BaseKind | (string & {});

/** A workspace or a thread the search keeps to (Tab on its row). A thread
 *  that is a bot's conversation names that bot in `conversationOf`, as every
 *  thread target does (`conversationOf` in rows). */
export type Place =
  | { kind: 'workspace'; workspaceId: string; name: string }
  | { kind: 'thread'; threadId: string; workspaceId: string; title: string; conversationOf?: string };

/** One kind alone, by its prefix or opened from its group (a drill-in). */
export interface KindLens {
  kind: Kind;
  via: 'prefix' | 'drill';
}

/**
 * One term of a pack's kind (a ticker's symbol) and the threads and
 * conversations that name it, opened from that kind's row.
 */
export interface TermLens {
  term: string;
  /** The kind whose row it was opened from, which draws the view's head row and names it. */
  of: Kind;
  via: 'drill';
}

/** What a view shows alone, and how it was asked for. */
export type Lens = KindLens | TermLens;

export const isTermLens = (lens: Lens | null | undefined): lens is TermLens => !!lens && 'term' in lens;

/** One view of the palette: everything or one lens, everywhere or within a place. */
export interface ViewSpec {
  place: Place | null;
  lens: Lens | null;
}

/** Something a row can do: run (the palette closes first), open another view of the palette over this one, or edit the row in the field. */
export type PaletteAction = {
  /** Unique within its row: what waits for it names it by this, and the list keys it. */
  id: string;
  label: string;
  icon: Icon;
} & (
  | {
      effect: 'run';
      run: () => void;
      /** What it goes by is still being read (where new work goes, what a link is), so it waits for that. */
      pending?: boolean;
    }
  | { effect: 'open'; view: Lens }
  | {
      /** Edits a value of the row in the palette's field, over its actions: Enter saves it, Esc goes back to them. */
      effect: 'edit';
      /** What the field holds as the edit starts, selected. */
      value: string;
      /** What the field asks for once emptied. */
      placeholder: string;
      /** The longest value the server takes. */
      maxLength?: number;
      /** Runs once the palette has closed, with a value that changed and is not empty, trimmed. */
      save: (value: string) => void;
    }
);

export interface PaletteItem {
  /** Unique across the whole list: the selection follows it, not a position. */
  id: string;
  icon: Icon;
  title: string;
  /** More text the row is found by but never shows: aliases, a description, a section. */
  keywords?: string;
  /**
   * A code the row is also found by, whole or by its start (a thread's
   * handle, `nvda-margins-4821`). A row found by it alone shows it as its lead.
   */
  code?: string;
  /** Spans of `title` the query matched, bolded. */
  spans?: [number, number][];
  /** Set in the data face before the title (a ticker's symbol). */
  lead?: string;
  /**
   * A row of a pack's kind: which kind, which draws its mark and its
   * reading, and the pack's own name for what the row shows.
   */
  of?: { kind: Kind; key: string };
  /** Muted text after the title: where it lives, when, what it is. */
  meta?: string;
  /** Amber glyph: only the row that hands work to the agent. */
  accent?: boolean;
  /** A thread pinned to the top of its workspace: a quiet pin at the row's end. */
  pinned?: boolean;
  /** A second line: the words a conversation matched, after who said them. */
  detail?: { label: string; text: string; spans?: [number, number][] };
  /** What the preview pane shows while the row is selected. */
  preview?: PreviewTarget;
  /** What Tab narrows the search to: the workspace or thread the row is. */
  place?: Place;
  /** The first is what Enter (and, when it opens a view, →) does, and the footer names it; the rest are offered on →. */
  actions: [PaletteAction, ...PaletteAction[]];
}

export interface PaletteGroup {
  id: string;
  label: string;
  items: PaletteItem[];
  /** What its header opens, for a pointer: this kind of result alone. */
  open?: Lens;
}

export type PreviewTarget =
  /** The turn a conversation match is in, or the subagent's report or group chat message it is. */
  | { kind: 'turn'; threadId: string; turnIndex: number; side: 'user' | 'agent'; messageId?: string; taskId?: string; postId?: string; conversationOf?: string }
  /** A thread's latest exchange. */
  | { kind: 'thread'; threadId: string; conversationOf?: string }
  /** What a row of a pack's kind shows, drawn by that kind. */
  | PackPreviewTarget;

export interface PackPreviewTarget {
  kind: 'pack';
  of: Kind;
  key: string;
}
