import type { ComponentType } from 'react';
import type { LucideIcon } from 'lucide-react';
import type { InlineCardProps, PanelProps } from '@/pages/ChatAgent/components/charts/cardReaders';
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

/**
 * What a pack adds to the transcript's cards, from
 * `src/packs/<name>/slots/chat.ts(x)`. Read where the cards are, so its
 * components ride the chat's own chunk. `tabs` is how the chat lays out the
 * pack's file panel tabs (`filePanel` keeps and draws them), read by the owner's
 * chat and a share alike.
 */
export interface ChatPart {
  cards?: Readonly<Record<string, CardEntry>>;
  tabs?: Readonly<Record<string, PackTabView>>;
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
