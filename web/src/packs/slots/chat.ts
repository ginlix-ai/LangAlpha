import type { ComponentType } from 'react';
import type { TFunction } from 'i18next';
import type { LucideIcon } from 'lucide-react';
import type { ToolApprovalState, UserMessage, WakeupArrival } from '@/types/chat';
import type { WakeNotice } from '@/types/wakeups';
import type { ProgressData, ProgressDensity, ProgressRecord } from '@/lib/jobProgress/records';
import type { InlineCardProps, PanelProps } from '@/pages/ChatAgent/components/charts/cardReaders';
import type { ContentSegmentRecord, MessageRecord, ToolCallProcessRecord } from '@/pages/ChatAgent/components/messageList/types';
import type { ProjectedMessage } from '@/pages/ChatAgent/components/messageList/turnProjection';
import type { Anchor } from '../types';
import type { AppAction, PackTabView, PackTarget } from './filePanel';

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

/** A wakeup row a kind draws as its own, in place of the timed kinds' divider words. */
export interface WakeupRowFace {
  /** Whether the row is the kind's: every notice of it is the kind's, or the row says so itself (`legacy`). */
  claims(arrival: WakeupArrival): boolean;
  text(arrival: WakeupArrival, t: TFunction, locale: string): string;
  /** The row's mark, in place of the alarm clock. */
  Glyph: ComponentType<{ arrival: WakeupArrival }>;
  /** The attribute the row carries its source on, in place of `data-wakeup`. */
  marker: string;
}

/**
 * How the transcript names one kind of wakeup a pack adds, by the kind the
 * server sends (`WakeNotice.kind`); the server's own `at` and `cron` are
 * base's. A kind nothing in this build registers reads as its label, else as
 * its kind's name.
 */
export interface WakeupRowKind {
  /** What set a notice off, for one the agent gave no label (the quiet fold, a row of several kinds); '' for nothing to say. */
  trigger(notice: WakeNotice, t: TFunction, locale: string): string;
  /** The notice as a clause of a row's text; null, or none, to read as its name. */
  clause?(notice: WakeNotice, t: TFunction, locale: string): string | null;
  /** A wake turn's words when every notice that started it is this kind's; `label` lists their clauses. */
  woke?(label: string, t: TFunction): string;
  row?: WakeupRowFace;
}

/** What the transcript hands a pack's card for a call stopped for approval. */
export interface ApprovalCardProps {
  data: ToolApprovalState;
  /** Absent, with `onReject`, on a replay: nobody can answer the stop now. */
  /** `terms` is the proposal as the card showed it, from one whose terms the
   *  user can change: what they said yes to is what their answer carries. */
  onApprove?: (terms?: Record<string, unknown>) => void;
  onReject?: (message?: string) => void;
  /** The approved call has not answered yet, so no result exists to settle against. */
  resultPending?: boolean;
  /** The approved call produced no result and no longer can. */
  resultLost?: boolean;
}

/**
 * A reason the thumbs-down form offers. `value` is what the rating stores and
 * the team's report lists, so it stays English and stable; the label is
 * `report.thumbs.categories.<key>` in the user's language.
 */
export interface IssueCategory {
  value: string;
  key: string;
}

/** What a pack's renderer gets for one progress slot of its kind. */
export interface ProgressRenderProps {
  /**
   * The slot's latest record, cleaned and clamped; its generic fields are the
   * job's own words. Its payload is `data` alone, never `record.data`.
   */
  record: ProgressRecord;
  /**
   * The slot's last `data`, which a record without one keeps: untrusted JSON
   * from the job's code, drawn as text and never as markup.
   */
  data: ProgressData | undefined;
  /** No line for a minute: draw it muted, without a live mark. */
  stale: boolean;
  /**
   * How much room it has: `compact` in the tray and the Status panel. A
   * subagent's row, a button, draws the generic line instead, so a renderer
   * may draw a control of its own.
   */
  density: ProgressDensity;
}

/** How a pack draws its own kind of progress slot (`<pack>.<name>`). */
export interface ProgressKind {
  Render: ComponentType<ProgressRenderProps>;
}

/**
 * What a pack adds to the transcript's cards, from
 * `src/packs/<name>/slots/chat.ts(x)`. Read where the cards are, so its
 * components ride the chat's own chunk. `tabs` is how the chat lays out the
 * pack's file panel tabs (`filePanel` keeps and draws them), read by the owner's
 * chat and a share alike. `blocks` are the kinds of block it adds to a
 * message, by a name of their own. `wakeups` names the wakeup kinds it adds.
 * `userDecks` draw under a user's message, after the widgets it attached,
 * each nothing for a message that carries nothing of the pack's. `approvals`
 * are the cards it draws for a call stopped for approval, by the field of the
 * call's state (`PackApprovalFields`) that claims it: a call holding that
 * field draws the pack's card, and any other the generic one. `appActions`
 * are what a running app's card offers in its menu, in pack order.
 */
export interface ChatPart {
  cards?: Readonly<Record<string, CardEntry>>;
  tabs?: Readonly<Record<string, PackTabView>>;
  blocks?: Readonly<Record<string, MessageBlockKind>>;
  wakeups?: Readonly<Record<string, WakeupRowKind>>;
  userDecks?: readonly ComponentType<{ message: UserMessage }>[];
  approvals?: Readonly<Record<string, ComponentType<ApprovalCardProps>>>;
  appActions?: readonly AppAction[];
  /** Reasons the thumbs-down form offers about what the pack brings, placed among base's by key. */
  issueCategories?: readonly (IssueCategory & { place: Anchor })[];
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
  /**
   * A call whose record is a frozen copy of what the Status panel shows live:
   * a click on its row opens the panel instead while the thread's tray holds
   * the watch. False for a call whose record is all there is (a stop).
   */
  liveInStatus?: (args: ToolCallArgs | undefined) => boolean;
}

/**
 * How the transcript names a pack's tools, from
 * `src/packs/<name>/slots/chatTools.ts`. Apart from the cards, since every
 * surface that lists a call reads these and draws no card.
 */
export interface ChatToolsPart {
  tools: Readonly<Record<string, ToolDisplayEntry>>;
}

/**
 * How a pack draws the progress slots of its own kinds, by kind
 * (`<pack>.<name>`), from `src/packs/<name>/slots/chatProgress.tsx`. Apart
 * from the cards, since the tray, the Status panel, a call's detail and a
 * pack's panel draw a job's progress and no card. A kind no build carries
 * draws as the generic line.
 */
export interface ChatProgressPart {
  kinds: Readonly<Record<string, ProgressKind>>;
}
