/**
 * Session-level types and interrupt tables for the chat message engine.
 * Extracted verbatim from useChatMessages module scope (W1); useChatMessages
 * remains the public composition root and re-exports the public ones.
 */

import type React from 'react';
import type { ChatMessage, TurnModel } from '@/types/chat';
import type { ActionRequest, ToolCallData } from '@/types/sse';
import type { ReportSource, Speed } from '@/types/api';
import type { SubagentTokenUsage } from '../utils/tokenUsage';
import type { DecisionTarget } from './interrupts/toolApprovalCard';
import type { StreamRefs, UpdateSubagentCard } from './streamRefs';
import type { RetryNotice } from './stream/autoRetry';
import type { NextSummary, ThreadTokenTotals } from '../utils/api/messages';
import type { TokenUsage } from './tokenUsage';
import type { CliQueueWait } from '@/lib/claudeCodeQueue';

// --- Internal types for useChatMessages ---

/** React state setter for messages array. */
type SetMessages = React.Dispatch<React.SetStateAction<ChatMessage[]>>;

/** Pending HITL interrupt state. */
interface PendingInterrupt {
  type: string;
  interruptId?: string;
  assistantMessageId?: string;
  questionId?: string;
  proposalId?: string;
  toolCallId?: string;
  /** The run that raised it: a reattach to another run of the thread is how
   *  the view learns it was answered elsewhere. Null when not known. */
  runId?: string | null;
}

/** Loosely-typed SSE event — all event shapes merged. */
// TODO: type properly — use discriminated union from src/types/sse.ts
interface SSEEvent {
  event?: string;
  agent?: string;
  content?: string | Record<string, unknown>;
  content_type?: string;
  role?: string;
  turn_index?: number;
  _eventId?: number | string;
  // Set by the thread mux on a frame from a channel still replaying the
  // backlog that existed when it opened; cleared by chan_caught_up.
  _replay?: boolean;
  timestamp?: string | number;
  metadata?: Record<string, unknown>;
  tool_calls?: ToolCallData[];
  /** On `task_frames_omitted`: how many frames were left out, the calls they
   *  made, and the prose they close on. */
  frame_count?: number;
  tool_call_count?: number;
  closing_text?: string;
  tool_call_id?: string;
  tool_call_chunks?: Array<{ id?: string; name?: string; args?: string }>;
  finish_reason?: string;
  /** On a `reasoning_signal` progress: the estimate for the thought so far. */
  tokens?: number;
  /** On the `tool_calls` frames of a reply that stopped short: how. */
  early_end?: string;
  phase?: 'commentary' | 'final_answer';
  artifact_type?: string;
  artifact_id?: string;
  artifact?: Record<string, unknown>;
  payload?: Record<string, unknown>;
  thread_id?: string;
  messages?: Record<string, unknown>[];
  interrupt_id?: string;
  action_requests?: ActionRequest[];
  status?: string;
  signal?: string;
  action?: string;
  error?: string;
  message?: string;
  input_tokens?: number;
  output_tokens?: number;
  total_tokens?: number;
  threshold?: number;
  /** Cache-read input tokens of a `token_usage` call, held in `input_tokens`. */
  cached_tokens?: number;
  /** The model's context window, on a `token_usage` call. */
  context_limit?: number;
  original_message_count?: number;
  /** About how many tokens a summary being written has written so far. */
  summary_tokens?: number;
  offloaded_args?: number;
  offloaded_reads?: number;
  /** Discriminator carried by several event families; `order_approval` on an
   *  interrupt the order gate raised. */
  kind?: string;
  position?: number;
  active_tasks?: string[];
  can_reconnect?: boolean;
  is_shared?: boolean;
  run_id?: string;
  /** On a report-back's `metadata` frame: what it reports, for the row a live
   *  attach draws, since no user message comes with it. */
  report_source?: ReportSource;
  /** ISO instant the turn's run settled, on a terminal `user_message` only.
   *  A live turn hears it on its run's `run_end`. */
  run_completed_at?: string;
  /** The server's measured thinking time, on a `reasoning_signal` close. Both
   *  replay paths and the live stream read it, so it is stated rather than
   *  left to the index signature below. */
  elapsed_ms?: number;
  /** ISO instant that run began, beside `run_completed_at`. */
  run_started_at?: string;
  /** When the run began and settled, and when the message it answers was
   *  saved, epoch ms, on a `run_end` frame. Older servers send none. */
  started?: number;
  finished?: number;
  sent?: number;
  /** What the thread has used, on a `run_end` frame. */
  token_totals?: ThreadTokenTotals | null;
  /** What the thread's next send summarizes first, on a `run_end` frame. */
  next_summary?: NextSummary | null;
  /** Where each sandbox image the run's reply named was captured, by the path
   *  as written, on a `run_end` frame. */
  images?: Record<string, string>;
  /** Whether a bot's chat draws nothing of the turn, as the server decided
   *  it, on a settled turn's `user_message` and on a `run_end` frame. */
  posted_nothing?: boolean;
  /** The model that wrote the reply, on visible text, bot posts, run_end and replayed user_message. */
  reply_model?: TurnModel | null;
  [key: string]: unknown;
}

/**
 * Transient model-resilience status surfaced as a pill above the chat input
 * during streaming: the provider is retrying the current model, or has fallen
 * back to a secondary. Cleared on the first content/tool event, on error, on
 * stream end, and on stop.
 */
export type ModelStatus =
  | { kind: 'retrying'; model: string; attempt: number; maxRetries: number }
  | { kind: 'fallback'; fromModel: string; toModel: string; paidBy?: string; provider?: string };

/**
 * What a turn waits on before its answer can go on, each drawn as a line
 * under the transcript (`TranscriptStatus`) and gone when the wait ends or
 * the stream does: the workspace starting, `false` when it is not or
 * `'archived'` on the slow restore from cold storage (widen the union when
 * the backend adds a `sandbox_state`); a send held on a thread mutation (the
 * `turn_held` reason: 'compact', 'offload', 'handoff', or another or empty),
 * null when it is not held; a Claude Code turn waiting for one of its
 * computer's CLIs, null when it waits for none; and its computer, which
 * dropped and is tried again for a minute. Past that the turn ends its
 * stream and waits on the server (`ComputerWait`).
 */
export interface TurnStatus {
  workspaceStarting: false | 'starting' | 'archived';
  turnHeld: string | null;
  cliQueue: CliQueueWait | null;
  /** The turn is trying its computer again after it dropped. */
  computerAway: boolean;
  /** The computer a Home turn runs on, as its stream said: the cloud
   *  computer standing in for Home's, null for Home's own, absent until the
   *  stream says. */
  homeStandIn?: string | null;
}

export const NO_TURN_STATUS: TurnStatus = { workspaceStarting: false, turnHeld: null, cliQueue: null, computerAway: false };

/**
 * Suggestion surfaced as a pill above the chat input after a turn was
 * answered by a fallback model: the user-configured `fromModel` had trouble;
 * offer switching to `toModel`, the model that actually answered.
 */
export interface FallbackSuggestion {
  fromModel: string;
  toModel: string;
}


/** Model options for send/edit/regenerate. */
interface ModelOptions {
  model?: string | null;
  reasoningEffort?: string | null;
  speed?: Speed | null;
  /**
   * Widget context snapshots attached to this send. Stored on the
   * UserMessage so the chat history can render them as inline chip cards
   * below the user bubble (like attachments).
   */
  widgetSnapshots?: import('@/lib/chatContext/contextSnapshot').WidgetContextSnapshot[];
  /**
   * The subagents setting for the thread this send creates. A send on a live
   * thread carries none: the row's PATCH is its only writer.
   */
  subagentsAllowed?: boolean;
  /**
   * The effort and speed the thread this send creates keeps as its own
   * (`useThreadTuning`), apart from `reasoningEffort`/`speed`, which are
   * this turn's. A send on a live thread carries none, for the same reason.
   */
  reasoningEffortOverride?: string;
  speedOverride?: Speed;
  /** In a shared workspace, the thread this send creates is shared with
   *  everyone there from its first message; absent, its starter's alone. */
  sharedWithWorkspace?: boolean;
  /**
   * The file comments this send carries, as its bubble shows them. Their ids
   * go out as `artifact_comment_ids` with its `reading`, and the message is
   * the note typed with them, which may be empty.
   */
  artifactComments?: import('@/types/api').ArtifactCommentsShown;
}

/** What a fresh send takes beyond the model options an edit or regenerate does. */
interface SendOptions extends ModelOptions {
  /** While a turn runs, wait for it to end and open the next one, rather
   *  than steer it. */
  nextTurn?: boolean;
  /**
   * The send opens its turn with no message of its own: the model reads only
   * its additionalContext, and the reply is the first bubble the turn shows.
   * A reload draws none for it either, since its stored query is empty.
   */
  hiddenOpener?: boolean;
  /** The title of the thread this send creates, in place of one generated
   *  from its message. A send on a live thread leaves the title alone. */
  threadTitle?: string;
  /**
   * What the composer held when it sent this. Should the server not keep the
   * send while the host has the transcript out of view (`returnsUnsent`), it
   * goes back to the composer as this, and the message leaves the transcript,
   * where a failed reply's Retry would wait unseen.
   */
  draft?: import('@/components/ui/chat-input.types').ComposerDraft;
  /** This turn starts without the summary a cold thread would get first. An
   *  edit, regenerate or Retry takes it as an argument of its own. */
  keepFullContext?: boolean;
  /** What the packs add to the request (a chart's view, so the agent's
   *  snapshot paints the same view), as the body spells it. */
  packContext?: import('@/packs/wire').PackRequestContext;
  /**
   * Told the thread the send goes to as its request is taken, which is when
   * the file comments it carries are on their way, and never a new chat's
   * placeholder; a send that never takes one (nothing to send, a stop during
   * a new thread's create) never tells.
   */
  onTaken?: (threadId: string) => void;
}

/** Offload batch ref state. */
interface OffloadBatch {
  args: number;
  reads: number;
  timer: ReturnType<typeof setTimeout> | null;
  msgId?: string | null;
  /** What the timer will write, so a replay that ends can write it now. */
  flush?: () => void;
}

/** Callbacks for handleContextWindowEvent. */
interface ContextWindowCallbacks {
  getMsgId: () => string | null;
  nextOrder: () => number;
  setMessages: SetMessages;
  setTokenUsage: React.Dispatch<React.SetStateAction<TokenUsage | null>>;
  /** A live call adds to the totals; a replayed one is already in them. */
  live: boolean;
  setIsCompacting: ((v: string | false) => void) | null;
  /** How far the summary being written has got; a live stream's only. */
  setCompactionTokens?: (tokens: number) => void;
  insertNotification: (text: string, variant?: 'info' | 'success' | 'warning', detail?: string) => void;
  t: (key: string, opts?: Record<string, unknown>) => string;
  offloadBatch: React.MutableRefObject<OffloadBatch>;
}

/** Subagent history entry, one per task in the history snapshot (`subagents/historyStore.ts`). */
interface SubagentHistoryEntry {
  taskId: string;
  description: string;
  prompt: string;
  type: string;
  messages: Record<string, unknown>[];
  status: string;
  /** Ledger failure reason, present for any task that settled with one — a
   *  stop as well as a failure. Surfaced in the detail view header and on the
   *  inline card, so neither a "Failed" nor a "Stopped" card is unexplained. */
  error?: string;
  /** That reason's machine spelling (``credit_stop``, ``transport_lost``, …). */
  errorType?: string;
  toolCalls: number;
  tokenUsage: SubagentTokenUsage;
  currentTool: string;
  /** Start (epoch ms) of the newest run whose transcript the history
   *  projection contained — the run-level watermark the mux drain guard
   *  filters against. */
  projectedRunStartedMs?: number;
  /** When the task's latest run last started, finished or delivered its
   *  result (epoch ms), as the ledger read it at load. */
  lastActivityMs?: number;
  /** Reduced workflow-run progress, present only for a workflow run task
   *  (type 'workflow'), rebuilt from replayed workflow_lifecycle events. */
  workflowRun?: import('./subagents/workflowRunState').WorkflowRunState;
  /** Earlier runs' events whose transcript is still to be read, ahead of
   *  `messages`; `toolCalls` counts their calls too (`deferredRuns.ts`). */
  deferred?: SSEEvent[];
  /** Owning workflow run's agent id, present only for a workflow child —
   *  such tasks are hidden from the sidebar and reached via the run's card. */
  ownerTaskId?: string;
}

/** Per-task ref state used by stream handlers.
 *  messages is Record<string, unknown>[] to match the handler module's MessageRecord type. */
interface TaskRefs {
  contentOrderCounterRef: { current: number };
  currentReasoningIdRef: { current: string | null };
  currentToolCallIdRef: { current: string | null };
  messages: Record<string, unknown>[];
  runIndex: number;
  /** Live accumulator for a workflow run task's workflow_lifecycle reducer. */
  workflowRun?: import('./subagents/workflowRunState').WorkflowRunState;
}

/** History interrupt info stored during replay. */
interface HistoryInterruptInfo {
  type: string;
  assistantMessageId: string;
  questionId?: string;
  proposalId?: string;
  interruptId?: string;
  /** The tool call the interrupt paused, when its action request names it (a
   *  dispatch does): only that call's result may settle the card. */
  toolCallId?: string;
  /** Where a stopped call's verdict is looked up, decided when the interrupt
   *  was read so no settler has to rebuild it from the card id. Present only on
   *  a `tool_approval` entry. */
  target?: DecisionTarget;
  answer?: string | null;
}

/** Subagent history data accumulated during replay. */
interface SubagentHistoryData {
  messages: Record<string, unknown>[];
  events: SSEEvent[];
  description?: string;
  prompt?: string;
  type?: string;
  /** Backend-stamped real task status from replayed task artifacts (running|completed|cancelled). */
  status?: string;
  /** Backend-stamped ledger failure reason, present for any task that
   *  settled with one — a stop as well as a failure. */
  error?: string;
  /** The reason's machine spelling (``credit_stop``, ``transport_lost``, …). */
  errorType?: string;
  /** Owning workflow run's agent id, for a workflow child whose owner is
   *  known from elsewhere: its own transcript never names it. */
  ownerTaskId?: string;
  /** Build-time stamp: start (epoch ms) of the newest run whose transcript
   *  the projection actually claimed — NOT the ledger's latest run, which
   *  can still be executing and deliberately excluded from the payload. */
  projectedRunStartedMs?: number;
  /** Read-time stamp: when the latest run last started, finished or
   *  delivered its result (epoch ms). */
  lastActivityMs?: number;
}

/** Refs passed to createStreamEventProcessor and its processEvent closure:
 *  the handler-facing bag plus the fields only the main stream carries. */
interface StreamProcessorRefs extends StreamRefs {
  steeringAtOrderRef?: { current: number | null };
  updateSubagentCard?: UpdateSubagentCard;
  unresolvedHistoryInterruptRef?: React.MutableRefObject<HistoryInterruptInfo[]>;
  /** Set when the stream ended on the server's `retry`, or on an `error` that
   *  names its recovery; whoever ends the stream hands it to
   *  `settleRetryNotice` instead of finalizing the bubble. */
  retryNotice?: RetryNotice;
}

/** Pair state tracked per turn_index during history replay. */
interface PairState {
  contentOrderCounter: number;
  reasoningId: string | null;
  toolCallId: string | null;
  /** Steering batches delivered in this pair so far. It keys the ids of the bubbles a batch adds, so a replay mints the same ids as the last one. */
  steeringBatches: number;
}



export type {
  SetMessages, TokenUsage, PendingInterrupt,
  SSEEvent, ModelOptions, SendOptions, OffloadBatch, ContextWindowCallbacks,
  SubagentHistoryEntry, TaskRefs, HistoryInterruptInfo, SubagentHistoryData,
  StreamProcessorRefs, PairState,
};
