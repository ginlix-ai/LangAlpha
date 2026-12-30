import type { UploadFailure } from '@/lib/partUpload';
import type { WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import type { Speed } from '@/types/api';

/** Where a composer file's upload stands. */
export type TileUpload =
  /** `percent` sent; null once the bytes are in and the server is storing them. */
  | { status: 'uploading'; percent: number | null }
  /** `readyAt`: when the server had it, which its expiry counts from. */
  | { status: 'ready'; attachmentId: string; readyAt: number }
  | { status: 'failed'; failure: UploadFailure };

/**
 * A file in the composer. It uploads from the moment it is added; the message
 * names it by its attachment id once it is ready.
 */
export interface FileAttachment {
  id: string;
  file: File;
  type: string;
  upload: TileUpload;
}

/** A whole file, whose `@path` is a word of the draft. */
export interface FileMention {
  kind: 'file';
  path: string;
}

/** One of the person's threads, named with `@`. */
export interface ThreadMention {
  kind: 'thread';
  /** What its link names it by: its handle, or its id where that is what names it to every reader. */
  ref: string;
  title: string;
  /** What stands for it in the draft, which reads as its title. */
  token: string;
  /** Its workspace, whose members alone may be told its title (`useMentionMenu`);
   *  absent on one read back from a message, which was told already. */
  workspaceId?: string;
}

/** One of the person's bots, named with `@`. */
export interface BotMention {
  kind: 'bot';
  /** What an agent messages it by, and so what the message says. */
  handle: string;
  name: string;
  /** What stands for it in the draft, which reads as its name. */
  token: string;
}

/** Where a quote came from, which is what the agent is told. */
export type QuoteOrigin =
  | { kind: 'file'; path: string; label: string; lineStart?: number | null; lineEnd?: number | null; lineCount: number }
  /** `message` is the bubble quoted from. A quote read back from what was sent no longer knows it. */
  | { kind: 'message'; speaker: string; message?: string };

export interface QuoteContext {
  kind: 'quote';
  snippet: string;
  /** What the user wrote about the quote; goes out right after it. */
  reply?: string;
  from: QuoteOrigin;
}

export interface QuoteMention extends QuoteContext {
  /** The words standing for the quote in the draft; it goes out where they sit. */
  token: string;
}

/**
 * What goes out beside the draft without being a word of it: a long paste, a
 * question on a chart's layer, a sheet range. A range's `locator` is where in the file it
 * came from, in the file's own vocabulary (`Model!B4:D9`). Fragment syntax
 * without the `#`, so `@path#locator` round-trips back through `parseFragment`
 * as a link the agent can answer with.
 */
export type ChipContext = { kind: 'chip'; label: string; snippet: string } & (
  | { source: 'paste' | 'chart'; path?: never; locator?: never }
  | { source: 'side-chat'; parentId: string; sideId: string; bookmark: string; throughTurn: number; after: string | null; branch?: number; reset?: boolean; resetPrefixes?: string[]; returnedKey?: string; path?: never; locator?: never }
  | { source: 'range'; path: string; locator: string }
);

/** What the draft holds as a token (`mintToken`), drawn there as a chip. */
export type TokenMention = ThreadMention | BotMention | QuoteMention;

export type MentionedFile = FileMention | TokenMention | ChipContext;

/** What a surface outside the composer hands it (`ChatInputHandle.addContext`). */
export type ContextPayload =
  | FileMention
  | QuoteContext
  /** Images for the next message and words for the draft. `files` is empty when
   *  only an image's address is known. */
  | { kind: 'attachment'; files: File[]; text?: string }
  /** A card for the deck: a picture and what it shows, sent and removed together. The
   *  send waits while it is being made; null, where it could not be, adds none. */
  | { kind: 'card'; card: Promise<WidgetContextSnapshot | null> }
  | ChipContext;

export interface SlashCommand {
  type: string;
  name: string;
  skillName?: string;
  description?: string;
  aliases?: string[];
}

/**
 * A thread's own reasoning effort and speed, over what Settings gives its
 * model. Null follows Settings; undefined is a thread whose row has not been
 * read, which claims neither.
 */
export interface ThreadTuning {
  reasoningEffort: string | null | undefined;
  speed: Speed | null | undefined;
}

export interface ModelOptions {
  model: string | null;
  /** This turn's level, as the composer shows it; null names none, and the
   *  server runs the thread's own, else Settings. */
  reasoningEffort: string | null;
  speed: Speed | null;
  /** Per-message market-watch toggle — stamps live prices for tracked tickers. */
  marketWatch?: boolean;
  /** The Subagents pick of a composer with no thread host, for the thread its
   *  send starts; absent leaves the user's default to the server. */
  subagentsAllowed?: boolean;
  /** The effort and speed picks of a composer with no thread host, which
   *  the thread its send starts keeps as its own; absent follows Settings.
   *  `reasoningEffort`/`speed` stay the turn's level either way. */
  reasoningEffortOverride?: string;
  speedOverride?: Speed;
  /**
   * Widget context snapshots attached via the deck rail. Forwarded to the
   * backend as `additional_context` items of `type: "widget"`. Image-bearing
   * snapshots also produce a sibling `type: "image"` MultimodalContext item;
   * see `widgetSnapshotsToContexts` in `pages/ChatAgent/utils/fileUpload.ts`.
   */
  widgetSnapshots?: WidgetContextSnapshot[];
  /** While a turn runs, queue this message to be the next one. */
  nextTurn?: boolean;
}

/** A file a send carries, already on the server under `attachmentId`. */
export interface ReadyAttachment {
  file: File;
  attachmentId: string;
  type: string;
  /** When the server had it ready, which its expiry counts from; unknown is now. */
  readyAt?: number;
}

/** A file coming back to the composer: given back by a send, or kept in a
 *  draft under its tile's `id`. With an `attachmentId` the server holds it
 *  still; without one it uploads again. */
export interface HeldFile {
  id?: string;
  file: File;
  type: string;
  attachmentId?: string;
  /** When the server had it ready; unknown is now. */
  readyAt?: number;
}

/**
 * What the box held when a send took it, as the person wrote it: the text
 * before any snippet is spelled out into it, and the pills beside it. A host
 * whose send fails out of the person's sight hands it back (`giveBack`).
 */
export interface ComposerDraft {
  text: string;
  files: ReadyAttachment[];
  mentions: MentionedFile[];
  commands: SlashCommand[];
  /** The cards in its deck. */
  widgetSnapshots?: WidgetContextSnapshot[];
}

/** A draft on its way back to the box, whose files may have to upload again. */
export interface ReturnedDraft extends Omit<ComposerDraft, 'files'> {
  files: HeldFile[];
}

/**
 * One send from the box: the box as the person wrote it, which a host whose
 * send fails out of their sight hands back whole, and what the send carries
 * beyond it.
 */
export interface ComposerSend extends ComposerDraft {
  /** The text the send carries: the person's, with each snippet spelled out into it. */
  message: string;
  modelOptions: ModelOptions;
}

/**
 * Where a send goes: the Chief of Staff, which answers in Home,
 * or the selected workspace's analyst. Both run the full agent, so the scope
 * is a target, not a mode.
 */
export type ComposerScope = 'all' | 'workspace';

export type { Workspace } from '@/types/api';
