import type { ComponentType, ReactNode } from 'react';
import type { TFunction } from 'i18next';
import type { LucideIcon } from 'lucide-react';
import type { ContextPayload } from '@/components/ui/chat-input.types';
import type { CommentAsk, CommentUi } from '@/pages/ChatAgent/components/viewers/html/comments/useCommentUi';
import type { PanelWidthKind } from '@/pages/ChatAgent/components/filePanel/panelWidths';
import type { Anchor } from '../types';
import type { PackTabFeeds } from '../wire';

/**
 * An ask for a pack's kind of tab: which kind, and the kind's own words for
 * what to show. The chat lands it on the panel as a target (with a `seq`), and
 * a card's click names one.
 */
export interface PackTarget {
  kind: 'pack';
  packKind: string;
  ask: object;
}

/** What a pack tab's strip entry says: its name, and the line its hint adds. */
export interface TabLabel {
  name: string;
  detail: string | null;
}

/**
 * How the panel keeps one kind of tab a pack adds. `S` is what a tab of the
 * kind holds and `A` what an ask for one says; the panel holds both opaquely
 * and hands them back only to the kind that made them.
 */
export interface PackTabKind<S extends object = object, A extends object = object> {
  /** A stored entry of this kind, its `kind` included, read back; null drops it, as any entry this build cannot read. */
  parse(stored: Readonly<Record<string, unknown>>): S | null;
  /** What is stored after `kind`, in the order it is written. */
  store(spec: S): Record<string, unknown>;
  /**
   * What the tab shows, as one string: two tabs of a kind showing the same are
   * one tab, so an open of it comes back to the tab that has it.
   */
  id(spec: S): string;
  /** The `id` an ask opens, or null for an ask no tab could show. */
  viewOf(ask: A): string | null;
  /**
   * The tab an ask opens, given the one already showing that view, if any.
   * `panelWorkspaceId` is the panel's own workspace, the one an ask or a tab
   * that names none is in.
   */
  open(ask: A, existing: S | null, panelWorkspaceId?: string): S;
  /** The comment an ask brings forward once its tab is up. */
  focusOf?(ask: A): CommentAsk | null;
  /**
   * The source an ask reads its feed from (`FilePanelPart.sources`), if it
   * reads one: a host leaves out an ask whose source no offered pack serves
   * (`packTabOffered`, `@/lib/packTabs`).
   */
  sourceOf?(ask: A): string | null;
  /** Told the view the reader picked (an open, a switch, a step back), on a strip that is kept. */
  picked?(view: string, workspaceId: string): void;
  label(spec: S, t: TFunction): TabLabel;
  icon: LucideIcon;
  /** Never stored: what it shows ends with the page. */
  ephemeral?: true;
  /** One tab of the kind at most, which every open brings forward. */
  singleton?: true;
}

/** What the panel hands a pack tab's body. */
export interface PackTabProps<S extends object = object> {
  spec: S;
  tabId: string;
  workspaceId: string;
  /** Keeps the tab on its view with what the reader changed there. */
  onChange(spec: S): void;
  /** Moves the tab to another view of its kind, folding it into a tab that already shows that one. */
  onRetarget(spec: S): void;
  onAddContext: ((ctx: ContextPayload) => void) | null;
  /** Leaves the panel for the page that shows an ask of this kind whole; null where the host has none. */
  onOpenPage: ((ask: object) => void) | null;
  /** The panel's comment controls, where the owner keeps comments. */
  commentUi: CommentUi | null;
  /** The panel is the one in front. */
  active: boolean;
  /**
   * Drawn on a page about what it was asked for (`PackTabEmbed`): nothing in
   * the body leaves that view, such as a replay's Exit, since leaving it would
   * leave the page nothing. The body may still move within it (another
   * symbol, another interval).
   */
  fixedView?: true;
}

/** A body for one kind, typed by its spec: the panel hands it only specs its kind's `parse` or `open` made. */
export function tabBody<S extends object>(Body: ComponentType<PackTabProps<S>>): ComponentType<PackTabProps> {
  return Body as ComponentType<PackTabProps>;
}

/**
 * Something a new tab opens on, offered in the tree's pinned row and the new
 * tab menu among the live views (the browser's), never on a read-only panel.
 */
export interface PackLauncher {
  key: string;
  /** Among the live views, next to the browser's or an earlier pack's. */
  place: Anchor;
  /** The tab kind it opens, one of the pack's own. */
  kind: string;
  labelKey: string;
  icon: LucideIcon;
  /** What it opens on, for the panel's workspace; `persist` is false on a strip nothing keeps. */
  ask(where: { workspaceId: string; persist: boolean }): object;
}

/** An HTML file the owner's panel frames, as a page action is handed it. */
export interface PageView {
  workspaceId: string;
  path: string;
  /** The thread beside the panel. */
  threadId: string | null | undefined;
}

/** Something a pack offers on a framed page, after its comment tools in the panel's crumb row. */
export interface PageAction {
  key: string;
  Action: ComponentType<PageView>;
}

/** A running app, as a card in the transcript or the panel's tab on it shows one. */
export interface AppView {
  /** Its private `/a/` link, absent while it is minted. */
  link: { code: string } | null | undefined;
  title: string;
  /** The page of it the surface shows. */
  path: string | null | undefined;
  workspaceId: string | null;
  threadId: string | null | undefined;
}

/** An app action as each surface draws it. */
export interface AppActionFaces {
  /** An item of the card's menu, after its own. */
  menuItem: ReactNode;
  /** A button in the panel's crumb row, after the link's copy. */
  button: ReactNode;
}

/**
 * Something a pack offers on a running app. `Offer` is mounted with the
 * surface that shows the app, whatever that surface draws, so what it reads
 * is read from the start; it hands its faces to `children`, which draws the
 * one the surface has a place for, where and when it has one.
 */
export interface AppAction {
  key: string;
  Offer: ComponentType<{ app: AppView; children: (faces: AppActionFaces) => ReactNode }>;
}

/**
 * Something a pack serves to a kind of tab another pack adds, such as an
 * account for its chart to replay. The two packs never import each other: the
 * kind's own pack says what a load returns (`PackTabFeeds`, `@/packs/wire`) and
 * checks it, and an ask of the kind names the source. A build without the kind
 * never reads its sources.
 */
export type PackTabSource<K extends keyof PackTabFeeds = keyof PackTabFeeds> = {
  [Kind in K]: {
    /** The tab kind it serves. */
    kind: Kind;
    /** The name an ask uses for it; unique among the kind's sources across the build's packs. */
    name: string;
    /**
     * What `ref` names. Rejects with `TabFeedNotFound` (`@/lib/tabSources`)
     * when there is none (a run that was deleted, a ref it does not know): the
     * tab shows that error's words and does not ask again. Any other rejection
     * may be asked again.
     */
    load(ref: string, opts: { workspaceId?: string; signal?: AbortSignal }): Promise<PackTabFeeds[Kind]>;
  };
}[K];

/**
 * The tabs a pack adds to the file panel, from
 * `src/packs/<name>/slots/filePanel.ts(x)`, read by the panel's own chunk.
 * Every kind has a body and every body a kind; the chat sizes them from the
 * pack's `chat.tabs`. `pageActions` and `appActions` are what the owner's
 * panel offers on a framed page and on a running app, in pack order.
 */
export interface FilePanelPart {
  tabs: Readonly<Record<string, PackTabKind>>;
  bodies: Readonly<Record<string, ComponentType<PackTabProps>>>;
  launchers?: readonly PackLauncher[];
  pageActions?: readonly PageAction[];
  appActions?: readonly AppAction[];
  /**
   * What the pack serves to tab kinds, other packs' included. A field here
   * rather than a slot of its own, since a kind that reads them is a file panel
   * part; two packs naming one source of a kind clash at load with the panel's
   * other tables.
   */
  sources?: readonly PackTabSource[];
}

/** Where the chat is, for a page that offers the way back to it. */
export interface PagePlace {
  workspaceId: string;
  /** Null for a chat with no thread yet. */
  threadId: string | null;
  returnTo: string;
  /** A comment the page opens on. */
  commentId?: string;
}

/**
 * How the chat lays out one kind of tab a pack adds, from the pack's
 * `chat.tabs`: read where the panel is sized and placed, apart from the
 * panel's own chunk.
 */
export interface PackTabView<A extends object = object> {
  width: PanelWidthKind;
  /** The narrowest the panel stands with this tab in front, the divider stopping there too. */
  minWidth?: number;
  /** Takes a sideways drag itself, so the phone's sheet does not close on one. */
  pans?: true;
  /** The page that shows an ask whole, where a phone has no tab strip and from the tab itself. */
  page?(ask: A, from: PagePlace): string | null;
  /** Open an app link beside the conversation. The first match in pack registration order wins. */
  askFromRoute?(route: string): A | null;
  /** On a share: what an ask opens there, and the key of what a signed-out reader is told instead; without it a share opens none. */
  share?: { ask(ask: A): A; signedOut?: string };
}
