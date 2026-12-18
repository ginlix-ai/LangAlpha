import type { SideChatSession } from './sideChat';
import type { RectAnchor, SelectionAnchor } from '../selectionQuote/quoteAnchor';
import type { FileLocation } from '../../utils/fileLocation';
import type { MemoryTier } from '../../utils/agentPaths';
import type { BackupResponse } from '@/types/api';
import type { DriveLocation } from '@/lib/driveLinks';
import type { PackTarget } from '@/packs/slots/filePanel';
import type { DraftPostQuote } from '@/lib/composerDrafts';
import type { ThreadPostFile } from '@/types/bots';

export type { PackTarget };

// --- Types ---

export interface TreeNode {
  name: string;
  fullPath: string;
  children: TreeNode[];
  files: string[];
}

/** A quote from a file, with the source lines it could be traced to. */
export type FileQuoteAnchor = (SelectionAnchor | RectAnchor) & {
  lineStart?: number | null;
  lineEnd?: number | null;
  /** The file the words are in, where it is not the tab's: a framed page a link moved to. */
  path?: string;
};

export interface ContextMenuData {
  x: number;
  y: number;
  filePath: string;
}


export interface EditorTextSelectData {
  text: string;
  startLine: number;
  endLine: number;
  rect: { left: number; top: number; width: number; height: number } | null;
}

/** How the server settled a file reference; `matches` are ranked best first. */
export interface FileRefResolution {
  status: 'resolved' | 'ambiguous' | 'missing' | 'unavailable';
  path?: string;
  matches: string[];
  reason?: string;
}

export interface ApiAdapter {
  readFile?: (path: string) => Promise<{ content: string; mime?: string }>;
  readFileFull?: (path: string) => Promise<{ content: string }>;
  writeFile?: (path: string, content: string) => Promise<unknown>;
  downloadFile?: (path: string) => Promise<string>;
  downloadFileAsArrayBuffer?: (path: string) => Promise<ArrayBuffer>;
  triggerDownload?: (path: string) => Promise<void>;
  resolveFile?: (candidates: string[], recentWrites: string[]) => Promise<FileRefResolution>;
  /** The serve prefix, ending in `/`, a share's HTML is served under (the served
   *  URL is this plus the encoded path). Omitted, the owner's grant serves it. */
  servePrefix?: string;
}

/**
 * Who the panel shows the files to, decided once by the panel and handed to
 * whatever acts on it. Only the owner publishes, comments, and has a file's
 * record made by looking at it. A read-only panel is the owner looking at a
 * sibling's files, served under the grant like their own but changed in no
 * way, a record included. A member of a shared workspace is its owner
 * here: the records, publishing and comments are the workspace's, which
 * every member keeps. A share's visitor reads under the share's prefix.
 */
export type PanelAccess =
  | { kind: 'owner' }
  | { kind: 'readOnly' }
  | { kind: 'share'; servePrefix: string };

export type { UnsavedFile, UnsavedReason } from '@/types/api';

/** A finished backup, or the reason it did not run. */
export type BackupResult = Partial<BackupResponse> & { error?: string };

export interface SortOption {
  value: string;
  label: string;
}

// --- Tab kinds ---

/**
 * The kinds of tab the panel draws itself. A pack's tab is `pack` and names
 * its own kind (`packKind`), which is never one of these.
 */
export const BASE_TAB_KINDS = ['empty', 'file', 'memory', 'status', 'browser', 'preview', 'drive', 'tool', 'sources', 'message', 'chat', 'post', 'postFile'] as const;
export type BaseTabKind = (typeof BASE_TAB_KINDS)[number];

export function isBaseTabKind(kind: string): kind is BaseTabKind {
  return (BASE_TAB_KINDS as readonly string[]).includes(kind);
}

/** What the panel has in front, or is landing: a base kind, or the kind a pack's tab names. */
export type TabKindName = BaseTabKind | (string & Record<never, never>);

/** A target's kind as the panel is sized for it. */
export function targetKindName(target: { kind: string; packKind?: string }): TabKindName {
  return target.kind === 'pack' && target.packKind ? target.packKind : target.kind;
}

// --- Panel targets ---

/** The port range the sandbox preview endpoint serves; a tab outside it can never resolve. */
export const PREVIEW_PORT_MIN = 3000;
export const PREVIEW_PORT_MAX = 9999;

/** What a preview tab is opened with. The port is the identity; the rest is labelling. */
export interface PreviewSpec {
  port: number;
  title?: string;
  /** A path suffix on the served app, e.g. `/timeline.html`. */
  path?: string;
  command?: string;
}

/**
 * What a Drive tab shows: a place in the person's Drive (a folder, the memo
 * list, the trash, or a file with a memo's view of it), spelled as the Drive
 * page's address spells it. `entryId` is the open file's, learned once it is
 * read, so a tab whose file moved while it was not in front can find it again.
 */
export interface DriveTabSpec {
  loc: DriveLocation;
  entryId?: string;
}

/**
 * A tool tab identifies a call within one transcript. It holds no record of
 * its own; it reads the transcript's live one at render, since stream handlers
 * replace a call's record as its result lands, and a copy taken at click time
 * would show a running call forever.
 */
export interface ToolTabSpec {
  toolCallId: string;
  agentId?: string;
}

/** The host owns the conversation. A tab only identifies and labels it. */
export interface ChatTabSpec {
  chatId: string;
  title: string;
  sideChat?: SideChatSession;
}

/**
 * A group chat's message with its comments. The host owns the chat (its
 * people, bots and sends, `GroupChatPanelContext`); the tab names the message
 * and whose it is, for its name on the strip.
 */
export interface PostTabSpec {
  threadId: string;
  postId: string;
  /** Who wrote it, as the strip names it; null for nobody known. */
  byName: string | null;
  /** The reader's own message. */
  mine: boolean;
  /** Opened to comment: the box takes focus, these words quoted where there
   *  are some. The tab takes it once; absent where it came forward another way. */
  quote?: DraftPostQuote | null;
}

/**
 * A file on a group chat's post, read through the post. `messageId` is the
 * message the post is, or the one it comments on; `byName`, `mine` and `at`
 * are of the post the file is on, for the line naming it.
 */
export interface PostFileTabSpec {
  threadId: string;
  postId: string;
  messageId: string;
  file: ThreadPostFile;
  byName: string | null;
  mine: boolean;
  at: string;
  /** The post is a comment, not the message itself. */
  comment: boolean;
  /** Opened at a place: the message of that spot, which the tab shows once. */
  spot?: string;
}

/**
 * What the chat last asked the panel to show: one discriminated value, set by
 * the landing, consumed by `usePanelTarget` and cleared by the handled
 * callback once the tab it names has it. It is an ask, not the panel's state:
 * the strip decides what is in front.
 *
 * `dir` outlives the click that set it: it is the tree's active filter, shown
 * in the header and cleared by the back button. So it cannot also say that a
 * request happened, and `seq` does, counting the clicks. The same folder asked
 * for twice is two requests carrying one directory.
 */
export type PanelTarget =
  | {
    kind: 'file';
    path?: string | null;
    dir?: string | null;
    location?: FileLocation | null;
    seq?: number;
    /** Open in a tab of its own rather than the preview slot. */
    pin?: boolean;
    /**
     * A comment on the file to bring forward once its pin is placed, its card
     * open: a chat line naming it was clicked. HTML files only.
     */
    comment?: string | null;
  }
  /** A dev server the agent started in the sandbox; it opens as a tab in the
   *  Files panel. `seq` counts the asks, so the same port twice is two. */
  | ({ kind: 'preview'; seq: number } & PreviewSpec)
  /** A kind of tab a pack adds, opened as its kind says. */
  | (PackTarget & { seq: number })
  /**
   * A place in the person's Drive, opened as a Drive tab. `pin` keeps it out
   * of the loaned slot, as a file's does.
   */
  | { kind: 'drive'; seq: number; pin?: boolean; loc: DriveLocation }
  /** A tool call's result, opened as a tab in the Files panel. */
  | ({ kind: 'tool'; seq: number } & ToolTabSpec)
  | ({ kind: 'chat'; seq: number } & ChatTabSpec)
  /** A turn's provenance, opened as a tab in the Files panel. */
  | { kind: 'sources'; seq: number; messageId: string }
  /** A message another thread's agent sent, by the server's id for it, opened whole as a tab in the Files panel. */
  | { kind: 'message'; seq: number; messageId: string }
  /** An entry in the reader's memory store, opened in the singleton Memory tab. */
  | { kind: 'memory'; seq: number; key: string; tier: MemoryTier }
  /** The live market watch, opened in the singleton Status tab. */
  | { kind: 'status'; seq: number }
  /**
   * The computer's Browser tab: in front for a link the person opened there or
   * on a panel that opened for the agent, beside the tab in front on a panel
   * already in use. What it shows is the workspace's view, which the chat
   * drives directly rather than through an ask.
   */
  | { kind: 'browser'; seq: number; front: boolean }
  /** A group chat message's tab, which takes over the one message tab there is. */
  | ({ kind: 'post'; seq: number } & PostTabSpec)
  /** A file on a group chat's post, on loan like a Drive file unless pinned. */
  | ({ kind: 'postFile'; seq: number; pin?: boolean } & PostFileTabSpec);

/**
 * The kinds the panel consumes on arrival and clears once handled. A memory
 * target outlives its arrival: the tab it opens selects the entry once the
 * store's list resolves, and clears the target itself then. Either way the
 * clear names the ask's `seq`, so an ask landed in between is kept.
 */
export const ONE_SHOT_KINDS = ['file', 'preview', 'pack', 'drive', 'tool', 'sources', 'message', 'chat', 'status', 'browser', 'post', 'postFile'] as const satisfies readonly PanelTarget['kind'][];
export type OneShotKind = (typeof ONE_SHOT_KINDS)[number];

export function isOneShotKind(kind: PanelTarget['kind'] | null | undefined): kind is OneShotKind {
  return (ONE_SHOT_KINDS as readonly string[]).includes(kind ?? '');
}

/** A target as a caller states it; the landing stamps `seq`. */
export type UnsequencedTarget = PanelTarget extends infer T ? (T extends { seq?: number } ? Omit<T, 'seq'> : T) : never;

/** Stamp an ask with its sequence number, so the same ask twice arrives twice. */
export function stampTarget(target: UnsequencedTarget, seq: number): PanelTarget {
  return { ...target, seq } as PanelTarget;
}

export function fileTarget(
  path: string,
  { location = null, pin = false, comment = null }: { location?: FileLocation | null; pin?: boolean; comment?: string | null },
  seq: number,
): PanelTarget {
  return stampTarget({ kind: 'file', path, location, pin, ...(comment && { comment }) }, seq);
}

/** `''` is the workspace root, not the absence of a folder. */
export function dirTarget(dir: string, seq: number): PanelTarget {
  return stampTarget({ kind: 'file', dir }, seq);
}
