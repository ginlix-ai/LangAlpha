/** Chat message types, content segments, and process records */

import type {
  Attachment,
  HandoffThreadSettings,
  ToolCallData,
  ToolCallResultData,
  ProvenanceEnvelopeKey,
  ProvenanceEvent,
} from './sse';
import type { PageLinkSpec, StructuredError } from '@/utils/rateLimitError';
import type { PlanBilled } from '@/api/model';
import type { CliWait } from '@/lib/claudeCodeQueue';
import type { AgentMessageSenderKind, DispatchingAgent, ReportOutcome } from './api';
import type { CommandFailureReason, CommandTool } from './commands';
import type { ThreadPostFile } from './bots';
import type { PackApprovalFields, PackCommandReportProvenance } from '@/packs/wire';

// --- Content Segments (discriminated union) ---

export interface ReasoningSegment {
  type: 'reasoning';
  reasoningId: string;
  order: number;
}

/** Where each chunk of a streamed text segment ended, newest first. Immutable,
 *  so extending a segment by a chunk is O(1) (see `session/stream/textChunks`). */
export interface TextChunkMark {
  readonly order: number;
  readonly end: number;
  readonly prev: TextChunkMark | null;
}

export interface TextSegment {
  type: 'text';
  content: string;
  order: number;
  /** OpenAI Responses text-block phase, carried through but not yet rendered. */
  phase?: 'commentary' | 'final_answer';
  /** Set on text that arrived live: one segment holds a run of chunks. */
  chunks?: TextChunkMark;
}

export interface ToolCallSegment {
  type: 'tool_call';
  toolCallId: string;
  order: number;
}

export interface SubagentTaskSegment {
  type: 'subagent_task';
  subagentId: string;
  order: number;
  resumeTargetId?: string;
}

/**
 * The card record a `SubagentTaskSegment` points at: what the Task/RunWorkflow
 * tool call recorded, plus the fields the stream stamps on it afterwards.
 *
 * `action` and `status` are `string` rather than unions on purpose — both come
 * off the wire and `normalizeAction` passes an unrecognized spelling through
 * verbatim. A parallel declaration of this record did narrow them, and the
 * narrowing was simply false; it survived only because the producer and the
 * reader both went through untyped bags and never met it.
 */
export interface SubagentTaskRecord {
  subagentId: string;
  description: string;
  prompt: string;
  /** Subagent name for a spawn; the workflow discriminant for a run. */
  type: string;
  /** Normalized card verb — `init` / `update` / `resume`, or an unrecognized
   *  wire spelling passed through verbatim. */
  action: string;
  status: string;
  /** Resume cards only: the `task:<id>` the follow-up call targets. */
  resumeTargetId?: string;
  /** The launch call's own reply — what `Task` or `RunWorkflow` returned, not
   *  the task's eventual outcome. A refused launch never starts a task, so for
   *  those this reply is the whole account of what happened. */
  result?: string;
  /** The reply itself was a failure, so nothing ran. Kept apart from `status`,
   *  which a started task's own settle can also set to `error`. */
  launchFailed?: boolean;
  /** Why a launch was refused, when the reply names a reason the user can be
   *  told in their own words (`result` is written for the model). */
  launchRefusal?: 'subagents_off';
}

/** A switch to another model, as the server reported it. The notice names
 *  the models and the payer when shown, since the catalog that names them can
 *  arrive after the event, and the language can change after both. */
export interface ModelFallbackNotice {
  /** Manifest keys. */
  from: string;
  to: string;
  /** Who pays for `to`, the server's `billing_type`. */
  paidBy?: string;
  /** The provider `to`'s call went through, which names a sign-in's plan. */
  provider?: string;
  /** The same model finishing at Standard, not a switch: the speed that had
   *  no room for the call. */
  leftSpeed?: 'fast' | 'flex';
}

/** A thread moved onto a model that keeps a session of its own (Claude
 *  Code), which opened on a brief of everything before. Manifest keys,
 *  named when shown as a fallback's are. */
export interface HandOffNotice {
  /** The model the thread was on, absent when the server put the brief
   *  together without a model. */
  from?: string;
  to: string;
}

/** Which expander toggle label a notification's detail takes. */
export type NotificationDetailKind = 'summary' | 'brief' | 'error' | 'message';

/**
 * What a notification draws beyond a plain labelled divider, one kind each.
 * `NOTICES` (`components/messageList/notices.tsx`) says how each kind is
 * drawn and whether a folded turn keeps it.
 */
export type SegmentNotice =
  /** A model switch, labelled when shown. */
  | ({ kind: 'fallback' } & ModelFallbackNotice)
  /** A hand-off to a model that keeps a session of its own, labelled when shown. */
  | ({ kind: 'handoff' } & HandOffNotice)
  /** A reply whose last request was billed to usage credits at a Claude
   *  plan's limit: a quiet notice line under it, not a divider. */
  | ({ kind: 'planBilled' } & PlanBilled)
  /** A Claude Code turn that waited for one of its computer's CLIs: a notice
   *  line where in the reply the wait happened. */
  | ({ kind: 'cliWait' } & CliWait);

export interface NotificationSegment {
  type: 'notification';
  /** The label of a plain divider. A notice has none: its own is written
   *  from it when shown. */
  content?: string;
  notice?: SegmentNotice;
  order: number;
  /** Optional longer text (e.g. the compaction summary) shown in an
   *  expandable panel beneath the notification label. */
  detail?: string;
  /** Picks the expander toggle label, 'summary' by default. */
  detailKind?: NotificationDetailKind;
  /** A compaction or offload of the context. One ahead of any work in its
   *  turn happened before the turn's message was read, so the transcript
   *  draws it above that message (`contextHead`). */
  context?: boolean;
}

export interface UserQuestionSegment {
  type: 'user_question';
  questionId: string;
  order: number;
}

export interface CreateWorkspaceSegment {
  type: 'create_workspace';
  proposalId: string;
  order: number;
}

export interface StartQuestionSegment {
  type: 'start_question';
  proposalId: string;
  order: number;
}

export interface AnalystSegment {
  type: 'delegate_to_analyst';
  proposalId: string;
  order: number;
}

export interface DeleteWorkspaceSegment {
  type: 'delete_workspace';
  proposalId: string;
  order: number;
}

export interface StopWorkspaceSegment {
  type: 'stop_workspace';
  proposalId: string;
  order: number;
}

export interface DeleteThreadSegment {
  type: 'delete_thread';
  proposalId: string;
  order: number;
}

export interface CreditPauseSegment {
  type: 'credit_pause';
  proposalId: string;
  order: number;
}

/** A direct MCP tool call (`mcp__<server>__<tool>`) stopped for approval. */
export interface ToolApprovalSegment {
  type: 'tool_approval';
  proposalId: string;
  order: number;
}

export type ContentSegment =
  | ReasoningSegment
  | TextSegment
  | ToolCallSegment
  | SubagentTaskSegment
  | NotificationSegment
  | UserQuestionSegment
  | CreateWorkspaceSegment
  | StartQuestionSegment
  | AnalystSegment
  | DeleteWorkspaceSegment
  | StopWorkspaceSegment
  | DeleteThreadSegment
  | CreditPauseSegment
  | ToolApprovalSegment;

// --- Process Records ---

export interface ReasoningProcess {
  content: string;
  isReasoning: boolean;
  reasoningComplete: boolean;
  order: number;
  _completedAt?: number;
  /** Wall clock at the start signal, for the live "thinking for" header. */
  _startedAt?: number;
  /** How long the model thought, from the server's complete signal when it
   *  carries one, else measured here. Absent when neither side knew. */
  elapsedMs?: number;
}

export interface ToolCallProcess {
  toolName: string;
  toolCall: ToolCallData | null;
  toolCallResult: ToolCallResultData | null;
  isInProgress: boolean;
  /** Still out, but its turn stopped for the user's answer. */
  isPaused?: boolean;
  isComplete: boolean;
  isFailed?: boolean;
  order: number;
  _createdAt?: number;
}

/** A provenance event without its stream and replay envelope. */
export type ProvenanceRecord = Omit<ProvenanceEvent, ProvenanceEnvelopeKey> & {
  /** The events whose costs `cost_credits` sums, when several paid calls
   *  are listed as one access. */
  cost_record_ids?: string[];
};

/**
 * Per-access discriminator appended to a provenance dedup key — `mcp_tool` only.
 *
 * Web/SEC/file sources have a per-access-unique `identifier` (a URL or path), so
 * the identifier alone separates two accesses. `market_data` repeats its ticker
 * identifier across calls, but each native tool call carries its own
 * `tool_call_id`, so the storage key stays distinct and the panel deck splits the
 * row by `result_sha256` on expand. An `mcp_tool` source has neither safeguard:
 * its identifier is `"server:tool"` (shared by every call to that tool) AND all
 * in-sandbox calls in one execute_code/bash block share that block's outer
 * `tool_call_id` — so two parts are added here to discriminate:
 *  1. `args_fingerprint` — separates calls with different inputs: get_stock_data
 *     for AAPL vs NVDA, or the same ticker over a different date range/interval.
 *  2. `result_sha256` — separates calls with IDENTICAL inputs that returned
 *     DIFFERENT data. Market data is time-varying, so the same query seconds
 *     apart is a distinct snapshot the agent reasoned over and earns its own
 *     card; collapsing on args alone would silently drop the earlier snapshot.
 *
 * This mirrors the backend persist dedup, which already keys on `result_sha256`.
 * Returns '' for non-mcp_tool (web sources keep their collapse-by-URL behavior).
 * When an mcp_tool body is too large to hash (sha nulled), it falls back to args.
 */
export function provenanceMcpKey(
  record: Pick<ProvenanceRecord, 'source_type' | 'args_fingerprint' | 'result_sha256'>,
): string {
  if (record.source_type !== 'mcp_tool') return '';
  const args = record.args_fingerprint ? JSON.stringify(record.args_fingerprint) : '';
  const sha = record.result_sha256 ?? '';
  return args || sha ? `${args}#${sha}` : '';
}

/**
 * Live-UI dedup key for a provenance record: `(source_type, identifier)`, plus
 * the per-access mcp_tool discriminator (args fingerprint + result hash; see
 * {@link provenanceMcpKey}), since an mcp_tool identifier is shared across calls.
 *
 * NOTE: web sources intentionally omit `result_sha256` here — the same URL
 * collapses to one row even when the DB keeps distinct shas. `mcp_tool` does
 * NOT omit it, because identical args can still return different data (live
 * market data). This per-source-type divergence is intentional.
 */
export function provenanceDisplayKey(
  record: Pick<
    ProvenanceRecord,
    'source_type' | 'identifier' | 'args_fingerprint' | 'result_sha256'
  > & {
    source_type?: ProvenanceRecord['source_type'];
    identifier?: string;
  },
): string {
  const base = `${record.source_type ?? ''} ${record.identifier ?? ''}`;
  const mcp = provenanceMcpKey(record);
  return mcp ? `${base} ${mcp}` : base;
}

/**
 * Count of distinct provenance sources by {@link provenanceDisplayKey}. The
 * single source of truth shared by the Sources pill and the Sources panel so
 * the displayed count and grouped rows can never silently diverge.
 */
export function countDedupedSources(
  records?: Record<
    string,
    Pick<ProvenanceRecord, 'source_type' | 'identifier' | 'args_fingerprint' | 'result_sha256'>
  > | null,
): number {
  if (!records) return 0;
  const seen = new Set<string>();
  for (const r of Object.values(records)) seen.add(provenanceDisplayKey(r));
  return seen.size;
}

/** A step of the agent's plan (`UpdatePlan`). */
export interface PlanStep {
  title: string;
  status: 'pending' | 'in_progress' | 'completed';
}

/** One plan update on its bubble. `order` is its place among the turn's
 *  events, which a steering split cuts by. */
export interface PlanSnapshot {
  order: number;
  steps: PlanStep[];
}

export interface PendingToolCallChunk {
  toolName: string | null;
  /** From the first chunk when the producer sends it; matches the landed call. */
  toolCallId: string | null;
  chunkCount: number;
  argsLength: number;
  firstSeenAt: number;
}

/** The top-level string arguments a streaming call's draft reads: a
 *  ShowWidget call's `html` and `title`, a send_message call's `text` and
 *  `target`. */
export type StreamedArg = 'html' | 'title' | 'text' | 'target';

/**
 * Where the scanner in `session/stream/callArgs.ts` stands in a call's
 * arguments, and the strings it has decoded so far.
 */
export interface CallArgsScan {
  /** Nesting depth: 1 inside the arguments object. */
  depth: number;
  /** Inside a string, and which: a top-level key, the value of a kept
   *  argument (`key` names it), or one skipped. */
  string: 'key' | 'value' | 'skip' | null;
  /** An escape begun and not finished: `''` right after the backslash, else
   *  the characters after it (`u12`). Null outside one. */
  escape: string | null;
  /** A decoded high surrogate waiting for its low half. */
  highSurrogate: string;
  /** The top-level key being read, then the last one read. */
  key: string;
  /** A top-level `:` was read and its value has not started. */
  expectValue: boolean;
  /** Each kept argument decoded so far, present once its string opens. */
  values: Partial<Record<StreamedArg, string>>;
}

/**
 * A main-agent ShowWidget call's widget before its artifact lands, drawn
 * from the call's arguments: while they stream (`scan` set) and, once the
 * call has landed, from all of them until the artifact replaces it or the
 * call ends without one.
 */
export interface WidgetDraft {
  /** The markup so far; null before the `html` argument opens. */
  html: string | null;
  title: string | null;
  /** The arguments' length so far, for the line shown before anything draws. */
  argsLength: number;
  /** The scanner, while the arguments are still being written. */
  scan?: CallArgsScan;
}

/**
 * A main-agent send_message call's text while its arguments stream, so a
 * bot's conversation can draw the message as it is written. Gone once the
 * call lands: the message then draws from the call's own arguments.
 */
export interface MessageDraft {
  tool: 'send_message';
  /** The text so far; null before the `text` argument opens. */
  text: string | null;
  /** Set once a `target` argument opens: the message goes to a chat app,
   *  not into this conversation. */
  target: string | null;
  scan: CallArgsScan;
}

/** A call drawn from its arguments as they stream, by its tool. */
export type CallDraft = ({ tool: 'ShowWidget' } & WidgetDraft) | MessageDraft;

/** An earlier message of a bot's conversation that one the bot posted
 *  quotes, as its `conversation_message` artifact names it. */
export interface ConversationQuote {
  /** The message's number in the conversation; never shown to people. A
   *  bot's message is found by it, as its own artifact's `number`. */
  number: number;
  author: 'user' | 'bot';
  /** Its words, cut to 1000 characters; may hold markdown. */
  text: string;
  /** The turn the message is in, which a jump pages in when it is not
   *  loaded; for a person's message with no `request_key`, the turn it
   *  opened. */
  turn_index: number | null;
  /** A person's message sent while a turn ran: its request key, as replay
   *  sends it. Null otherwise. */
  request_key: string | null;
}

// --- HITL Interrupt State Records ---

/** Where one approval card sits among the action requests its interrupt raised.
 *  The resume answers all of them in order, so the card carries its own slot. */
export interface ToolApprovalPosition {
  index: number;
  count: number;
}

/**
 * A stopped call's card. What a pack adds to it (an order the call would
 * place) is its `PackApprovalFields`, carried from the action request.
 */
export interface ToolApprovalState extends PackApprovalFields {
  status: 'pending' | 'approved' | 'rejected';
  /** The full `mcp__<server>__<tool>` name the interrupt named. */
  toolName: string;
  server: string;
  tool: string;
  args: Record<string, unknown>;
  interruptId?: string;
  /**
   * Where this call sits in its interrupt's action requests. One interrupt can
   * stop several calls at once, and the resume has to answer them in the order
   * it raised them, so each card carries its slot and the width of the batch.
   */
  actionIndex: number;
  actionCount: number;
  /** The tool call this card answers, when the interrupt named one. It is what
   *  joins the card to the result the call later produces. */
  toolCallId?: string;
  /**
   * The order attempt this card answers. Its presence is what makes the card
   * keyed: the resume names this id instead of trusting the slot, and a reload
   * settles the card from the id rather than from its position, so a batch
   * cannot hand one order the verdict the user gave another.
   */
  attemptId?: string;
  /** The reason typed on Reject, if any. */
  reason?: string | null;
}

export interface UserQuestionState {
  questionId?: string;
  question?: string;
  answered?: boolean;
  skipped?: boolean;
  answer?: string | null;
  options?: string[];
  allow_multiple?: boolean;
  interruptId?: string;
  status?: string;
}

export interface WorkspaceProposalState {
  proposalId?: string;
  status: string;
  question?: string;
  workspace_name?: string;
  workspace_description?: string;
  interruptId?: string;
}

export interface QuestionProposalState {
  proposalId?: string;
  status: string;
  workspace_id?: string;
  question?: string;
  interruptId?: string;
}

/** The model a run went out on, as the server reports it: the manifest key,
 *  the provider that served it (the keys of `llmProviderArt`), and the effort
 *  level it ran at, absent for a model with no levels. */
export interface RunModel {
  id: string;
  provider: string;
  effort?: string;
}

/** The main turn reports its model without a provider. */
export type TurnModel = Pick<RunModel, 'id' | 'effort'>;

/** A `delegate_to_analyst` hand-off, as the approval request carried it or,
 *  made without asking, as its result did (`utils/preapprovedCards.ts`). */
export interface AnalystProposalState {
  proposalId?: string;
  status: 'pending' | 'approved' | 'rejected';
  workspace_id?: string;
  workspace_name?: string;
  thread_id?: string;
  /** The thread's handle as the dispatch's result gave it; absent on older
   *  hand-offs and where the deployment has handles off. */
  handle?: string;
  /** `handle` is a placeholder (`thread-NNNN`) the thread's title replaces. */
  handle_placeholder?: boolean;
  question: string;
  interruptId?: string;
  /** The call that made the hand-off, which names it in the transcript. */
  tool_call_id?: string;
  /** A continuation's settings when proposed. Null means an older card
   *  without a snapshot. Only the result supplies thread_id for tracking. */
  destination?: HandoffThreadSettings | null;
  report_back?: boolean;
  /** The model the hand-off names for its turn; absent when it runs the
   *  thread's own or the user's default. */
  model?: string | null;
  /** The effort the hand-off names for its turn; absent when it runs at the
   *  thread's own. */
  effort?: string | null;
  /** Approved, but the dispatch failed (`utils/dispatchResult.ts`). */
  dispatch_failed?: boolean;
  /** With `dispatch_failed`: the failure left it unknown whether the run
   *  started, so the thread named may yet run it. */
  dispatch_unknown?: boolean;
  /** The hand-off's own run, as the dispatch's result named it. Absent on
   *  older proposals and when the dispatch's reply was lost. */
  run_id?: string;
  /** A hand-off steered into a run already going: its steer, which names the
   *  run that took it in, since `run_id` can end before reading it. Absent on
   *  older proposals and on a hand-off that started its own run. */
  steer_id?: string;
  /** The model and effort the hand-off's own run went out on, from the
   *  result's artifact. Absent on a steered hand-off, a lost reply and older
   *  proposals. */
  runs_on?: RunModel;
}

export interface SecretaryActionProposalState {
  proposalId?: string;
  status: string;
  actionType: 'delete_workspace' | 'stop_workspace' | 'delete_thread';
  workspace_id?: string;
  workspace_name?: string | null;
  thread_id?: string;
  interruptId?: string;
}

/**
 * ``resuming`` is the in-flight leg and exists because a resume can be refused:
 * admission re-runs the quota check and answers 429 without opening a turn, so
 * a click cannot be treated as success. Only an accepted run reaches
 * ``resumed``; a refusal returns the card to ``pending`` so a top-up can retry.
 */
export type CreditPauseStatus = 'pending' | 'resuming' | 'resumed';

export interface CreditPauseState {
  status: CreditPauseStatus;
  /** The quota service's denial copy, relayed verbatim — never authored here. */
  message?: string;
  /** Where the user resolves the denial, built by ``buildRateLimitError`` so a
   *  pause and a 429 banner offer the same destinations. */
  links?: PageLinkSpec[];
  interruptId: string;
}

// --- Chat Messages ---

/** A bot as an agent message names it (`AgentMessageBotWire`, as read by
 *  `readMessageBot`): the one it went to, or the one whose conversation sent
 *  it, as it was when the message went. */
export interface AgentMessageBot {
  botId: string;
  name: string;
  /** Without the `@`; empty when the server did not say. */
  handle: string;
}

/**
 * Where a message came from when nobody typed it in this view, named by the
 * label above it. The user's own messages carry none. Unrelated to a reply's
 * `provenanceRecords`, which are the sources it read.
 */
export type MessageProvenance =
  /** A turn an agent handed to this thread. `agent` is null on rows from
   *  before the dispatcher was recorded. */
  | { kind: 'agent'; agent: DispatchingAgent | null; threadId: string | null }
  | { kind: 'automation'; automationId: string | null; name: string | null }
  /** `platform` is the chat app's key as a gateway sends it (`telegram`). */
  | { kind: 'channel'; platform: string }
  /** A subagent's instruction its main agent wrote: the spawn or resume
   *  prompt, or a follow-up. */
  | { kind: 'main_agent' }
  /** The two report-backs. Each is drawn as its label alone: the turn's own
   *  message is written for the model. */
  | {
      kind: 'analyst_report'; threadId: string; workspaceId: string | null; workspaceName: string | null;
      /** How the reported run ended; absent on older reports. */
      outcome?: ReportOutcome;
      /** The run reported on and the interrupted runs it continued, one of
       *  which its hand-off names; absent on older reports. */
      runIds?: string[];
      /** The hand-off steers those runs took in: empty when they took none,
       *  absent when unknown (a report from before the list, or one the
       *  server could not read it for), which cannot say. */
      steerIds?: string[];
    }
  | {
      kind: 'task_report'; taskId: string; displayId: string; description: string | null; failed: boolean;
      /** The subagent's role; absent on older reports. */
      subagentType?: string;
    }
  /** A background command of the agent's that ended. `toolCallId` is the
   *  call it started from, whose tool card the report opens; null for a
   *  command whose call had no id. */
  | ({
      kind: 'command_report'; tool: CommandTool; description: string | null; status: 'completed' | 'failed' | 'stopped';
      failureReason: CommandFailureReason | null;
      toolCallId: string | null;
    } & PackCommandReportProvenance)
  /** A message another thread's agent sent this one. Unlike the reports it is
   *  drawn with its text, which is the point of it; a share drops the text. */
  | {
      kind: 'agent_message'; threadId: string; workspaceId: string | null; workspaceName: string | null;
      senderKind: AgentMessageSenderKind; senderName: string | null; messageId: string; text: string | null;
      /** The bot whose conversation sent it; absent for any other sender and on older messages. */
      senderBot?: AgentMessageBot;
    }
  /** A member's call to this bot in a shared workspace's thread, drawn
   *  with what they wrote under where it came from. */
  | {
      kind: 'mention'; threadId: string; threadHandle: string | null; threadTitle: string | null;
      workspaceId: string | null; workspaceName: string | null; postId: string | null;
      senderName: string | null; text: string | null;
      /** The post's files; absent or empty for none. */
      files?: ThreadPostFile[];
      /** Who called the bot, when not its owner; absent for the owner's own call. */
      caller?: { userId: string; name: string | null } | null;
    }
  /** An automation saved from this thread that the server switched off. */
  | { kind: 'automation_stopped'; automationId: string; name: string };

/** One OHLCV bar a chart pick gave the agent. Times are ISO8601. */
export interface PreviewBar {
  time: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

/**
 * A region or price level a message picked on a chart carried, as its turn
 * keeps it: the card's fields, the time bounds and the bars the agent was
 * given, for the preview of what it read.
 */
export interface SelectionPreviewShape {
  selectionType: 'region' | 'price_level';
  symbol: string;
  timeframe: string;
  priceLow: number;
  priceHigh: number;
  comment?: string;
  timeStart?: string;
  timeEnd?: string;
  bars?: PreviewBar[];
  barsTruncated?: boolean;
}

/** The member who sent a turn in a shared workspace. */
export interface MessageSender {
  userId: string;
  name: string | null;
}

export type UserMessage = {
  id: string;
  role: 'user';
  content: string;
  contentType: 'text';
  timestamp: Date;
  isStreaming: false;
  isHistory?: boolean;
  /** The backend turn this bubble belongs to, stamped when it is created (see
   *  projectTurns). A paged transcript starts mid-thread, so position alone
   *  cannot name the turn. */
  turnIndex?: number;
  /** Run identified by replay or a stream attach, used only to verify turn links. */
  replayRunId?: string;
  attachments?: Attachment[];
  /**
   * Widget context snapshots attached to this message. Rendered as inline
   * chip cards below the user bubble (like attachments) and forwarded to the
   * backend via `additional_context`.
   */
  widgetSnapshots?: import('@/lib/chatContext/contextSnapshot').SentCard[];
  /**
   * Regions and price levels a message picked on a chart carried, read back
   * from its turn's query metadata and drawn as read-only cards below the
   * user bubble.
   */
  chartSelections?: SelectionPreviewShape[];
  /** The file comments this message sent, drawn under its note. `content`
   *  is that note wherever the row came from: the server keeps the block the
   *  agent read as the query, and every way a row comes in (a replay, a
   *  delivery) puts the note in its place. */
  artifactComments?: import('./api').ArtifactCommentsShown;
  /** Who sent it, when not the user in this view. A report-back's row has
   *  empty content and is drawn as this label alone. */
  provenance?: MessageProvenance;
  /** In a shared workspace, the member who sent it (replay and the live
   *  start frame both name them); absent everywhere else. */
  sender?: MessageSender;
  /** On a report-back's row only: the run it opened. History and a live
   *  attach can both draw that row, and know it by this. */
  runId?: string;
  /** On a Home turn that ran on the cloud stand-in while Home's own machine
   *  could not be reached: drawn as a quiet line under the message. */
  homeFallback?: import('./sse').HomeFallback;
  /** The turn's wait for its computer before it ran. */
  waited?: import('@/pages/ChatAgent/session/computerWait').Waited;
  steeringDelivered?: boolean;
  steering?: boolean;
  /** The request key this view sent the message under. A delivery that
   *  claims the bubble settles this key rather than its text, since another
   *  send of the same words may still be waiting on its answer. */
  requestKey?: string;
  /** On a steer, the run it was sent to. The view stamps a steer's turn from
   *  its own count, which may be behind; replay names a settled run's turn, so
   *  a reload places the steer by this. */
  steeredRunId?: string;
  /** On a steer, the server queued it under `requestKey` (its acceptance, or
   *  a status or duplicate answer naming it), so Send now can name it. A steer
   *  still on its way, or waiting behind a refused one, has none. */
  steerAccepted?: boolean;
  /**
   * On a failed steer, whether the server answered its POST with a refusal (a
   * 4xx). The server sends one before it queues a steer, so no delivery can be
   * this steer's. A failure with no such answer may have come after the
   * server took it.
   */
  queueRefused?: boolean;
  /**
   * Set while this message is parked during an in-progress compaction (the
   * backend 409s a POST mid-compaction). Rendered as a shimmer bubble like a
   * pending steering message; auto-sent (or steered) once compaction finishes,
   * and dropped if the user stops the compaction.
   */
  queued?: boolean;
  /** The server refused this send before it named a run, so it holds no row
   *  of it: the bubble opens no turn of the server's, and an edit of it goes
   *  out as a send. */
  unadmitted?: boolean;
  /** The reason a person gave for rejecting a paused call, which replay draws
   *  as a message: its turn carries on the one before it. */
  resumesPause?: true;
  /** Sent from this view, as against drawn from history, a replay or a
   *  reconnect: only such a bubble arrives with an entrance (isFreshSend). */
  sentHere?: true;
};

export type AssistantMessage = {
  id: string;
  role: 'assistant';
  content: string;
  contentType: 'text';
  timestamp: Date;
  isStreaming: boolean;
  isHistory?: boolean;
  /** The backend turn this bubble belongs to (see UserMessage.turnIndex). */
  turnIndex?: number;
  /** Run identified by replay or a stream attach, used only to verify turn links. */
  replayRunId?: string;
  /** The bubble a reconnect's bubble continues: where the same run's stream
   *  was writing when it dropped (`session/stream/continuedBubbles.ts`). */
  continues?: string;
  contentSegments: ContentSegment[];
  /** Where each sandbox image path the reply streamed was captured, from its
   *  run's `run_end`; a replayed reply has the URLs in its text instead. */
  capturedImages?: Record<string, string>;
  reasoningProcesses: Record<string, ReasoningProcess>;
  toolCallProcesses: Record<string, ToolCallProcess>;
  provenanceRecords?: Record<string, ProvenanceRecord>;
  /** Each plan update the bubble carried, newest last. */
  planSnapshots?: PlanSnapshot[];
  subagentTasks?: Record<string, SubagentTaskRecord>;
  pendingToolCallChunks?: Record<string, PendingToolCallChunk>;
  /** Calls drawn from their arguments: ShowWidget calls whose widget has not
   *  landed, and send_message calls still being written. By tool call id
   *  (`callDraftKey`, until a call streamed with no id has one). */
  callDrafts?: Record<string, CallDraft>;
  // HITL interrupt state
  userQuestions?: Record<string, UserQuestionState>;
  workspaceProposals?: Record<string, WorkspaceProposalState>;
  questionProposals?: Record<string, QuestionProposalState>;
  analystProposals?: Record<string, AnalystProposalState>;
  secretaryActionProposals?: Record<string, SecretaryActionProposalState>;
  creditPauses?: Record<string, CreditPauseState>;
  toolApprovals?: Record<string, ToolApprovalState>;
  // Runtime flags
  steering?: boolean;
  steeringDelivered?: boolean;
  isSteering?: boolean;
  error?: boolean | string;
  /** Why the turn failed, kept apart from `content` so whatever the turn
   *  streamed still renders as its reply. Absent when the failure shows in
   *  the chat input's banner instead. */
  structuredError?: StructuredError;
  /** A reply replay could not load (`replay_unavailable`). Its turn ran to
   *  the end, so it offers a Regenerate: the server refuses a Retry for a
   *  run that did not fail. */
  unloaded?: boolean;
  /** Set when the turn was stopped (live finalize or history replay of a
   *  stopped turn): `true` when its user stopped it, which the "⏹ Stopped"
   *  chip says, `suspension` when the account's suspension ended it, or
   *  `computer_lost` when its computer stopped answering and the turn was
   *  not carried on, each of which its own chip says. An `EarlyEnd` when
   *  nobody stopped it and its reply still never finished. */
  stopped?: TurnStop;
  /** The reply to a send the server refused before admitting it (see
   *  UserMessage.unadmitted). */
  unadmitted?: boolean;
  /** The reply to a send that drew no message of its own (a hidden opener),
   *  so it opens its turn on screen. A replay of the turn has no opener row
   *  to find this live copy by, and finds it by this instead. The replay
   *  flags its own copy too, and a turn with it offers no Regenerate
   *  (`hiddenOpenerTurns`). */
  hiddenOpener?: boolean;
  /** The reply to the person's answer to a pause (an approval, a question):
   *  a turn of its own on the server, with no message, that carries on the
   *  turn before it (`conversationVoice`). */
  resumesPause?: boolean;
  /** The server's verdict that a bot's chat draws nothing of the settled
   *  turn, said either way, from its replay or its run's `run_end`
   *  (`conversationVoice`). */
  postedNothing?: boolean;
  /** The run's resolved model, independent of later composer changes. */
  turnModel?: TurnModel;
  /** When the server saved the run as settled: from replay, the run's
   *  `run_end`, or a read of its times (`session/stream/runTimes.ts`). */
  completedAt?: number;
  /** When the server says that run began, with `completedAt`: later than the
   *  message it answers for a reply regenerated or retried. Absent from an
   *  older server's replay. */
  startedAt?: number;
  /** When the run began on this browser's clock, where the message it answers
   *  does not say: what a running turn counts from, and what a locally observed
   *  end is measured against. */
  clockFrom?: number;
  /** Local observation of completion, stop, or failure. Not set on transport
   * loss or a paused turn; the server's completedAt takes precedence. */
  completionObservedAt?: number;
};

/** How the model's reply stopped short, as the stream names it: cut off at
 *  its output limit, or declined by the model. */
export type EarlyEnd = 'length' | 'refusal';
export type TurnStop = true | 'suspension' | 'computer_lost' | 'not_sent' | EarlyEnd;

export type NotificationVariant = 'info' | 'success' | 'warning';

export type NotificationMessage = {
  id: string;
  role: 'notification';
  content: string;
  variant: NotificationVariant;
  timestamp: Date;
  /** Optional longer text (e.g. a compaction summary) surfaced via the
   *  notification's expand toggle. */
  detail?: string;
  /** Picks the expander toggle label, 'summary' by default. */
  detailKind?: NotificationDetailKind;
  /** A catalog key drawn in place of `content`, translated when shown so a
   *  replayed row follows a language switch. */
  labelKey?: string;
  /** Set on a wakeup's row, a price alert's included, which is drawn from
   *  this instead of `content`: a notification rides the turn it sits in, as
   *  the wakeup does. */
  wakeup?: WakeupArrival;
  isHistory?: boolean;
};

/**
 * Wakeups reaching the thread, drawn as one row: `delivered` landed inside a
 * running turn (one `steering_delivered` entry), `wake` started turn
 * `turnIndex`, whose quiet fold finds it by that turn. `legacy` marks a price
 * target's notice from before wakeups, whose row reads as a price alert even
 * when the notice names nothing.
 */
export type WakeupArrival =
  | { source: 'delivered'; notices: import('./wakeups').WakeNotice[]; legacy?: true }
  | { source: 'wake'; notices: import('./wakeups').WakeNotice[]; turnIndex: number; legacy?: true };

export type ChatMessage = UserMessage | AssistantMessage | NotificationMessage;

// --- Subagent Task Refs ---

export interface SubagentTaskRefs {
  contentOrderCounterRef: { current: number };
  currentReasoningIdRef: { current: string | null };
  currentToolCallIdRef: { current: string | null };
  messages: AssistantMessage[];
  runIndex: number;
}
