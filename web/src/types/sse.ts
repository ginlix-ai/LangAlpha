/** SSE event type union and per-event interfaces */
import type {
  OrderAction,
  OrderFailure,
  OrderRationale,
  OrderMode,
  OrderMoney,
  OrderPlan,
  OrderStatus,
  OrderSummary,
} from './orders';
import type { ArtifactCommentsShown, ReportSource, ThreadOrigin } from './api';
import type { SentCard } from '@/lib/chatContext/contextSnapshot';
import type { MarketTargetNotice } from '@/pages/ChatAgent/session/wakeupEvents';
import type { WakeNotice } from './wakeups';

/**
 * `error_type` on a task's terminal frame when the credit gate stopped it,
 * rather than something failing. Mirrors CREDIT_STOP_ERROR_TYPE in
 * src/harness/agent/wire.py by hand: change it there first, then here.
 */
export const CREDIT_STOP_ERROR_TYPE = 'credit_stop';

/** A turn a limit of the user's plan refused once its stream had begun: the
 *  frame has the quota service's words, and which limit as `limit_type`.
 *  Mirrors PLAN_LIMIT_ERROR_TYPE in src/server/services/platform_client.py. */
export const PLAN_LIMIT_ERROR_TYPE = 'plan_limit';

export type SSEEventType =
  | 'metadata'
  | 'reasoning_signal'
  | 'reasoning_content'
  | 'message_chunk'
  | 'tool_calls'
  | 'tool_call_result'
  | 'tool_call_chunks'
  | 'artifact'
  | 'provenance'
  | 'user_message'
  | 'workflow_status'
  | 'thread_created'
  | 'error'
  | 'model_retry'
  | 'model_fallback'
  | 'claude_code_queue'
  | 'steering_delivered'
  | 'task_steering_accepted'
  | 'interrupt'
  | 'finish'
  | 'turn_placement';

/** Base interface for all SSE events */
export interface BaseSSEEvent {
  event: SSEEventType;
  agent?: string;
  _eventId?: number | string;
  timestamp?: string | number;
}

/**
 * First event of every workflow stream. Announces the authoritative
 * ``run_id`` for this turn so the client can latch reconnect logic onto
 * it. Mirrors the langgraph_sdk SSE ``metadata`` payload.
 */
export interface MetadataEvent extends BaseSSEEvent {
  event: 'metadata';
  run_id: string;
  thread_id: string;
  /** The turn admission gave the run, the value replay names it by. Absent
   *  from a backend that predates it, where the view counts the turn itself. */
  turn_index?: number;
  // A wake turn's frame also names what woke it, as the turn's query row
  // keeps it, for the opener row a live attach draws, since no query row
  // comes with the stream: `wakeup` with its notices, or `market_target` for
  // a price target set before wakeups. Untrusted, and read only through
  // `wakeTurnOpener`, so not typed here.
}

export interface ReasoningSignalEvent extends BaseSSEEvent {
  event: 'reasoning_signal';
  content: 'start' | 'complete';
}

export interface ReasoningContentEvent extends BaseSSEEvent {
  event: 'reasoning_content';
  content: string;
}

export interface MessageChunkEvent extends BaseSSEEvent {
  event: 'message_chunk';
  content?: string;
  finish_reason?: string | null;
  /** OpenAI Responses text-block phase. Absent on every other provider. */
  phase?: 'commentary' | 'final_answer';
}

export interface ToolCallData {
  id: string;
  name: string;
  args?: Record<string, unknown>;
}

export interface ToolCallsEvent extends BaseSSEEvent {
  event: 'tool_calls';
  tool_calls: ToolCallData[];
}

export interface ToolCallResultData {
  content: string | unknown;
  content_type: string;
  tool_call_id: string;
  artifact?: unknown;
  /** The ToolMessage status the backend stamped, 'success' or 'error'. Absent
   *  only on turns persisted before the field rode the wire. */
  status?: string;
}

export interface ToolCallResultEvent extends BaseSSEEvent {
  event: 'tool_call_result';
  tool_call_id: string;
  content: string | unknown;
  content_type?: string;
  artifact?: unknown;
  status?: string;
}

export interface ToolCallChunksEvent extends BaseSSEEvent {
  event: 'tool_call_chunks';
  tool_call_chunks: Array<{
    id?: string;
    name?: string;
    args?: string;
  }>;
}

export interface ArtifactEvent extends BaseSSEEvent {
  event: 'artifact';
  artifact_type: string;
  artifact_id?: string;
  payload?: unknown;
}

export type ProvenanceSourceType =
  | 'web_search'
  | 'web_fetch'
  | 'file_read'
  | 'memo_read'
  | 'memory_read'
  | 'sec_filing'
  | 'market_data'
  | 'mcp_tool';

export interface ProvenanceEvent extends BaseSSEEvent {
  event: 'provenance';
  record_id: string;
  /** Originating agent: "main" or "task:{id}". Resolved by the streaming
   *  handler from the LangGraph namespace, so subagent records are attributed. */
  agent?: string;
  timestamp: string;
  source_type: ProvenanceSourceType;
  identifier: string;
  title?: string;
  /** Data-kind slug within this source type (e.g. "company_overview",
   *  "daily_prices"); i18n-mapped by the Sources panel. */
  detail?: string;
  provider?: string;
  tool_call_id?: string;
  args_fingerprint?: Record<string, unknown>;
  /** Tool-call arguments with secrets already redacted server-side. Redacted
   *  values are the literal string "[redacted]". May be absent/empty. */
  args?: Record<string, unknown>;
  result_sha256?: string;
  result_size?: number;
  result_snippet?: string;
  /** What reading this source cost the user, in credits. Absent or null on most. */
  cost_credits?: number | null;
  /** The data provider's website domain (e.g. "fiscal.ai"), set on `mcp_tool`
   *  sources from a paid data catalog; its favicon stands in for the typed icon. */
  site?: string | null;
  /** Replay envelope: added by GET /threads/{id}/messages/replay so the
   *  frontend can re-attach records to the right turn after reload. */
  turn_index?: number;
  response_id?: string;
  thread_id?: string;
}

/** The keys a `provenance` event carries for its transport, not its record. */
export type ProvenanceEnvelopeKey = 'event' | '_eventId' | 'turn_index' | 'response_id' | 'thread_id';

export interface WorkflowStatusEvent extends BaseSSEEvent {
  event: 'workflow_status';
  status: string;
  thread_id?: string;
}

export interface ThreadCreatedEvent extends BaseSSEEvent {
  event: 'thread_created';
  thread_id: string;
  workspace_id: string;
}

/** One entry in an ``error`` event's ``attempted_models`` list: a model the
 *  resilience middleware tried before the turn failed, with its own error. */
export interface AttemptedModel {
  model: string;
  error?: string;
  status_code?: number | null;
  attempts?: number;
}

/** Whose fault a failed turn was: the model provider's, this service's, or
 *  neither: the turn's own machine did not answer, or answered and could not
 *  be set up to run it. */
export type ErrorKind = 'upstream' | 'internal' | 'computer_unreachable' | 'computer_not_ready';

export interface ErrorEvent extends BaseSSEEvent {
  event: 'error';
  /** Legacy single-field message; newer backends send ``error``/``message``. */
  content?: string;
  error_type?: string;
  /** Enriched fields from ``stream_errors.error_event_data``. */
  error?: string;
  message?: string;
  /** With ``computer_unreachable`` and ``computer_not_ready``, the connect
   *  code is in ``error_code``. */
  error_kind?: ErrorKind;
  /** ``timeout``, ``unreachable``, ``not_connected``, ``install_failed`` or ``runtime_unavailable``. */
  error_code?: string;
  /** With either: the computer it was, when known. */
  computer_id?: string;
  computer_name?: string;
  status_code?: number | null;
  hints?: string[];
  /** User-configured (primary) model name, when the failure is model-attributable. */
  model?: string;
  /** Every model the resilience middleware attempted this turn (primary + fallbacks). */
  attempted_models?: AttemptedModel[];
}

/**
 * Emitted before the resilience middleware retries the SAME model after a
 * transient provider error. NOT persisted to history; DOES replay on
 * live-reconnect. ``attempt`` = number of calls that have already FAILED, so
 * the retry about to happen is ``attempt + 1`` of ``max_retries + 1`` total.
 */
export interface ModelRetryEvent extends BaseSSEEvent {
  event: 'model_retry';
  thread_id?: string;
  model: string;
  attempt: number;
  max_retries: number;
  error?: string;
  status_code?: number | null;
  delay_seconds?: number;
}

/**
 * Emitted when the resilience middleware gives up on one model and switches to
 * another. Persisted to history and replayed both on live-reconnect and in
 * history replay, so the transcript notification survives reload.
 */
export interface ModelFallbackEvent extends BaseSSEEvent {
  event: 'model_fallback';
  thread_id?: string;
  from_model: string;
  to_model: string;
  from_is_primary?: boolean;
  error?: string;
  status_code?: number | null;
  attempts_on_from?: number;
  /** Set where only the speed changed: `to_model` is `from_model`. */
  to_speed?: 'standard';
  /** The speed that had no room for the call, beside `to_speed`. Absent on
   *  events saved before Flex, which all left Fast. */
  from_speed?: 'fast' | 'flex';
}

/**
 * A Claude Code turn's wait for one of its computer's CLIs, which a computer
 * runs at most `cap` of at once. `waiting` while it waits; `admitted` once it
 * gets one after 5 s or more, which history replay sends again where the wait
 * happened; `cleared` once it gets one sooner, too short to note. `wait_id`
 * names the wait on every signal, since a turn that starts a second CLI can
 * wait twice. Read through `readCliQueue` (`lib/claudeCodeQueue.ts`).
 */
export interface ClaudeCodeQueueEvent extends BaseSSEEvent {
  event: 'claude_code_queue';
  thread_id: string;
  signal: 'waiting' | 'admitted' | 'cleared';
  wait_id: string;
  /** On `waiting` and `admitted`. */
  computer_id?: string;
  name?: string | null;
  running?: number;
  cap?: number;
  settable?: boolean;
  max?: number;
  /** On `admitted` and `cleared`: whole seconds the turn waited. */
  waited_s?: number;
}

/** A steer the run took in: the user's, or an agent's sent into the turn. */
export interface DeliveredSteer {
  content: string;
  /** Epoch seconds. */
  timestamp?: number;
  /** The surface it was sent from, as on a turn's query. */
  platform?: string;
  /** The key its send went out under; absent on older checkpoints. */
  request_key?: string;
  /** The account that sent it: in a shared workspace, the member whose name
   *  its caption carries. */
  user_id?: string;
  /** The agent that sent it (the Chief of Staff, Flash); absent when the user did. */
  origin?: ThreadOrigin;
  /** On a steer that sent file comments, what the chat shows for it. */
  artifact_comments?: ArtifactCommentsShown;
  /** The cards sent with it. */
  widget_contexts?: SentCard[];
  report_source?: never;
  market_alert?: never;
  wakeup?: never;
}

/** A finished task's or analyst's report the run took in, which carries no
 *  words of the user's. A share drops `report_source`, which leaves an empty
 *  steer that draws nothing. */
export interface DeliveredReport {
  content: '';
  /** Epoch seconds. */
  timestamp?: number;
  report_source: ReportSource;
  market_alert?: never;
  wakeup?: never;
}

/** A price alert on one of the thread's targets that the run took in: one
 *  notice, as a wake turn's metadata lists them, and no words of the user's. */
export interface DeliveredMarketAlert {
  content: '';
  /** Epoch seconds. */
  timestamp?: number;
  market_alert: MarketTargetNotice;
  report_source?: never;
  wakeup?: never;
}

/** A wakeup's notice that the run took in: one per entry, after the reports
 *  and alerts and ahead of the user's steers. */
export interface DeliveredWakeup {
  content: '';
  /** Epoch seconds. */
  timestamp?: number;
  wakeup: WakeNotice;
  report_source?: never;
  market_alert?: never;
}

/** One entry of a delivery. The server lists its reports, alerts and
 *  wakeups ahead of the user's steers, the order the model reads them. */
export type SteeringDeliveredEntry = DeliveredSteer | DeliveredReport | DeliveredMarketAlert | DeliveredWakeup;

export function isDeliveredReport(entry: SteeringDeliveredEntry): entry is DeliveredReport {
  return entry.report_source !== undefined;
}

/** A wakeup's notice, or a price target's from before wakeups. */
export type DeliveredNotice = DeliveredMarketAlert | DeliveredWakeup;

/** A notice the run took in, which moved its wakeup on the server and draws
 *  its row under the notice's own id. */
export function isDeliveredNotice(entry: SteeringDeliveredEntry): entry is DeliveredNotice {
  return entry.market_alert !== undefined || entry.wakeup !== undefined;
}

/** A steer, the user's or an agent's, as against a report or a notice: the
 *  only entry that claims a steer this view queued, and the only one that
 *  spends the boundary an acceptance set. */
export function isDeliveredSteer(entry: SteeringDeliveredEntry): entry is DeliveredSteer {
  return !isDeliveredReport(entry) && !isDeliveredNotice(entry);
}

export interface SteeringDeliveredEvent extends BaseSSEEvent {
  event: 'steering_delivered';
  messages: SteeringDeliveredEntry[];
}

export interface TaskSteeringAcceptedEvent extends BaseSSEEvent {
  event: 'task_steering_accepted';
  task_id: string;
  content: string;
  queue_position: number;
}

export interface UserMessageEvent extends BaseSSEEvent {
  event: 'user_message';
  content: string;
  metadata?: {
    attachments?: Attachment[];
    [key: string]: unknown;
  };
}

export interface Attachment {
  name: string;
  type: string;
  size?: number;
  url?: string;
  [key: string]: unknown;
}

export type {
  OrderAction,
  OrderFailure,
  OrderInstrument,
  OrderMode,
  OrderMoney,
  OrderPlan,
  OrderStatus,
  OrderSummary,
} from './orders';

/**
 * The order a stopped call would place, as the server summarizes it: the
 * normalized order plus who would place it and how.
 *
 * The interrupt and the receipt are drawn from this one map. Only `action` and
 * `mode` are guaranteed; every other field is what the vendor's adapter could
 * normalize out of the arguments, so each is read on its own and a missing one
 * is simply not drawn. This rides an order path where showing a stale or
 * invented number is worse than showing none.
 */
export interface OrderProposal extends OrderSummary {
  action: OrderAction;
  mode: OrderMode;
  vendor?: string | null;
  tool?: string | null;
  /** The vendor account, masked on every surface that draws it. */
  account_ref?: string | null;
  /** Absent where the user has no trading plan that speaks for it. */
  plan?: OrderPlan | null;
  rationale?: OrderRationale | null;
}

/** What the brokerage answered, mapped onto the attempt lifecycle. */
export interface OrderOutcome {
  status: OrderStatus;
  /** The vendor's own word for the state, kept because ours is a mapping. */
  raw_status?: string | null;
  vendor_order_id?: string | null;
  /**
   * Where the user has to go to finish this themselves. A staged instruction
   * only becomes an order once it is opened in the vendor's own client, and
   * this link is the only way there, so it is the card's primary affordance
   * whenever the vendor sent one.
   */
  action_url?: string | null;
  /** The tokens a later cancel needs (exchange, market, contract id). */
  route?: Record<string, string> | null;
  filled_qty?: string | null;
  avg_fill_price?: string | null;
  fees?: OrderMoney | null;
  failure?: OrderFailure | null;
  /** The reason a person typed when they rejected the order. The receipt is
   *  where the settled card reads it back from, so it survives a reload. */
  decision_message?: string | null;
  executed_at?: string | null;
  completed_at?: string | null;
  /** The ledger's stamp for an order a vendor listing stopped carrying; see
   *  `vendorNamedEnd`. Absent on a receipt frozen before it was sent. */
  unlisted_at?: string | null;
}

/**
 * The order receipt on a tool result's artifact, under `order_receipt`.
 *
 * One attempt's whole story: what was asked (`order`, the same map the
 * approval card was drawn from) and what came back (`outcome`). It rides the
 * ToolMessage, so a reload replaying the checkpoint draws the same card. A
 * rejected, refused or failed attempt carries one too, which is what lets the
 * card render an order that never reached a brokerage.
 */
export interface OrderReceipt {
  attempt_id: string;
  vendor?: string | null;
  tool?: string | null;
  action?: OrderAction | null;
  mode?: OrderMode | null;
  account_ref?: string | null;
  order?: OrderProposal | null;
  outcome: OrderOutcome;
}

export interface HandoffThreadSettings {
  model: string | null;
  effort: string | null;
}

export interface ActionRequest {
  type?: string;
  name?: string;
  description?: string;
  args?: Record<string, unknown>;
  question?: string;
  options?: string[];
  allow_multiple?: boolean;
  workspace_name?: string;
  workspace_description?: string;
  workspace_id?: string;
  thread_id?: string;
  report_back?: boolean;
  thread_settings?: HandoffThreadSettings | null;
  /** The hand-off: the model it names, or null for the thread's own. */
  model?: string | null;
  /** The hand-off: the effort it names, or null for the thread's own. */
  effort?: string | null;
  tool_call_id?: string;
  /**
   * The order attempt this request answers for. Its presence is what makes a
   * request keyed: the resume answers it by this id rather than by its slot,
   * and history settles its card by this id rather than by position.
   */
  attempt_id?: string;
  /** The order this call would place, or null for a call that places none. */
  order?: OrderProposal | null;
  /** credit_pause: the quota service's denial copy, relayed verbatim. */
  message?: string;
}

export interface InterruptEvent extends BaseSSEEvent {
  event: 'interrupt';
  interrupt_id?: string;
  /** `order_approval` for an interrupt raised by the order gate. Its action
   *  requests still carry the HITL shape, so the card renders the same way;
   *  the kind is what says the requests are keyed. */
  kind?: string;
  action_requests?: ActionRequest[];
  thread_id?: string;
  role?: string;
  finish_reason?: string;
  turn_index?: number;
}

export interface FinishEvent extends BaseSSEEvent {
  event: 'finish';
  finish_reason?: string;
}

/**
 * Where a Home turn ran while the machine Home lives on could not be reached:
 * on the user's cloud computer (`cloud_*`) standing in for it. `reason` is
 * `command` for a report-back from a command that ran there. Carried by the
 * `turn_placement` frame live and by the turn's query metadata on replay.
 */
export interface HomeFallback {
  computer_id: string;
  computer_name: string;
  cloud_computer_id: string;
  cloud_name: string;
  /** When the turn was admitted (ISO): the first hand-back after it holds its files. */
  at: string;
  reason: 'unreachable' | 'command';
}

/**
 * Sent once near the start of every Home turn: the cloud stand-in it runs on,
 * or null for Home's own computer, which on a retry clears the first attempt's.
 * A reconnect to a turn that ran there sends it again, with no id and no
 * `workspace_id`, ahead of the run's own frames.
 */
export interface TurnPlacementEvent extends BaseSSEEvent {
  event: 'turn_placement';
  home_fallback: HomeFallback | null;
  workspace_id?: string;
}

/** Discriminated union of all SSE events */
export type SSEEvent =
  | MetadataEvent
  | ReasoningSignalEvent
  | ReasoningContentEvent
  | MessageChunkEvent
  | ToolCallsEvent
  | ToolCallResultEvent
  | ToolCallChunksEvent
  | ArtifactEvent
  | ProvenanceEvent
  | WorkflowStatusEvent
  | ThreadCreatedEvent
  | ErrorEvent
  | ModelRetryEvent
  | ModelFallbackEvent
  | ClaudeCodeQueueEvent
  | SteeringDeliveredEvent
  | TaskSteeringAcceptedEvent
  | UserMessageEvent
  | InterruptEvent
  | FinishEvent
  | TurnPlacementEvent;
