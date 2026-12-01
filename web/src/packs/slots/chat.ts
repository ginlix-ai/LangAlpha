import type { ComponentType } from 'react';
import type { LucideIcon } from 'lucide-react';
import type { InlineCardProps, PanelProps } from '@/pages/ChatAgent/components/charts/cardReaders';
import type { ContentSegmentRecord, MessageRecord, ToolCallProcessRecord } from '@/pages/ChatAgent/components/messageList/types';
import type { ProjectedMessage } from '@/pages/ChatAgent/components/messageList/turnProjection';
import type { PackTabView, PackTarget } from './filePanel';

/**
 * How wide the detail panel opens for a result: a width in px, or `panel`,
 * the width the file panel opens at before a drag, for a result that needs
 * the room. Any other result opens at the panel's width for a data card.
 */
export type DetailWidth = number | 'panel';

/** One artifact type the chat draws as a card in the transcript. */
export interface CardEntry {
  Inline: ComponentType<InlineCardProps>;
  /**
   * The tools whose call draws this card. A call passes on its name before its
   * artifact arrives, and a live row that will become a card is not held back
   * for its minimum exposure.
   */
  tools?: readonly string[];
  /** The pack tab a click on the card opens, or null to open the tool's result as other cards do. */
  opens?: (artifact: Record<string, unknown>) => PackTarget | null;
  /** Kept when its turn folds: an outcome the turn produced rather than a lookup it made. */
  retained?: true;
  detailWidth?: DetailWidth;
}

/** The blocks of one kind a message draws, by the call each run of them sits after. */
export type BlocksByCall<C> = ReadonlyMap<string, readonly C[]>;

/** The blocks of one kind the report rows of a list draw, and what that leaves each message without. */
export interface ReportBlocks<C> {
  /** Under each report row, by the row's message id. */
  byReport: ReadonlyMap<string, readonly C[]>;
  /**
   * For each message of a turn a report row opens, what the row draws in its
   * place, as the kind's `plan` reads its `omit`: the message leaves it out.
   */
  leftByMessage: ReadonlyMap<MessageRecord, ReadonlySet<string>>;
}

/**
 * A kind of block a pack draws among a message's own (a chart's published
 * layers), built from what the message's calls returned. `C` is what one block
 * holds, which the transcript keeps opaquely and hands back only to this kind.
 */
export interface MessageBlockKind<C extends object = object> {
  /**
   * The blocks the message's calls make, by the call each run sits after, in
   * the order the segments give: called on every build of a message, so every
   * streamed chunk, and a message with none answers null. `segments` are the
   * message's in order; `omit` names what a report row draws in their place.
   */
  plan(
    segments: readonly ContentSegmentRecord[],
    toolCallProcesses: Readonly<Record<string, ToolCallProcessRecord | undefined>>,
    omit: ReadonlySet<string> | undefined,
  ): BlocksByCall<C> | null;
  /** The block's key in its message, which keeps one element across rebuilds. */
  key(content: C): string;
  /** Whether a rebuild's content draws as the last one did, so the block it had is kept. */
  same(a: C, b: C): boolean;
  /** Kept when its turn folds: something the turn produced, not a lookup it made. */
  retained?: true;
  /** Waits, while the message streams, for the prose above it to finish typing. */
  holdsForProse?: true;
  /** Drawn in the transcript; a report row draws it too, under its line. */
  Block: ComponentType<{ card: C }>;
  /**
   * The blocks under a list's report rows, from what each background
   * command's report carried (`commandReports` keeps it on the row), or null
   * when none draws any.
   */
  reports?(projected: readonly ProjectedMessage[]): ReportBlocks<C> | null;
}

/** A block kind for one content type, typed by it: the transcript hands it only content its own `plan` made. */
export function blockKind<C extends object>(kind: MessageBlockKind<C>): MessageBlockKind {
  return kind as unknown as MessageBlockKind;
}

/**
 * What a pack adds to the transcript's cards, from
 * `src/packs/<name>/slots/chat.ts(x)`. Read where the cards are, so its
 * components ride the chat's own chunk. `tabs` is how the chat lays out the
 * pack's file panel tabs (`filePanel` keeps and draws them), read by the owner's
 * chat and a share alike. `blocks` are the kinds of block it adds to a
 * message, by a name of their own.
 */
export interface ChatPart {
  cards?: Readonly<Record<string, CardEntry>>;
  tabs?: Readonly<Record<string, PackTabView>>;
  blocks?: Readonly<Record<string, MessageBlockKind>>;
}

/** The detail panel an artifact type opens in. */
export interface PanelEntry {
  Panel: ComponentType<PanelProps>;
  /** False for an artifact with nothing to draw, which the tool's text then says. */
  accepts?: (data: Record<string, unknown>, toolArgs?: Record<string, unknown>) => boolean;
}

/**
 * The detail panels a pack's artifacts open, from
 * `src/packs/<name>/slots/chatPanels.ts`. Apart from `chat`, since the panels
 * draw charts and load with the panel rather than on the chat's first paint.
 */
export interface ChatPanelsPart {
  panels: Readonly<Record<string, PanelEntry>>;
}

/** The arguments a tool row reads off a call. */
export interface ToolCallArgs {
  symbol?: string;
  query?: string;
  pattern?: string;
  url?: string;
  file_path?: string;
  filePath?: string;
  description?: string;
  name?: string;
  action?: string;
  [key: string]: unknown;
}

/** A `toolArtifact:inProgress.*` string, or null when the row is drawn without one (a test, a log). */
export type InProgressWords = ((key: string, options?: Record<string, unknown>) => string) | null;

/** How the transcript names a tool's call. */
export interface ToolDisplayEntry {
  /** Without a translation; with one, `toolArtifact:tool.<i18nKey>`. */
  displayName: string;
  i18nKey: string;
  icon: LucideIcon;
  /** The live row's words while the call runs; `processing...` when absent. */
  inProgress?: (args: ToolCallArgs | undefined, words: InProgressWords) => string;
  /** The settled row's pill, ahead of what its args say generically. */
  summary?: (args: ToolCallArgs) => string | null;
}

/**
 * How the transcript names a pack's tools, from
 * `src/packs/<name>/slots/chatTools.ts`. Apart from the cards, since every
 * surface that lists a call reads these and draws no card.
 */
export interface ChatToolsPart {
  tools: Readonly<Record<string, ToolDisplayEntry>>;
}
