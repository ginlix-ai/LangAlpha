/** SSE event names and the shapes their frames carry */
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

export interface ToolCallData {
  id: string;
  name: string;
  args?: Record<string, unknown>;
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

/** Whose fault a failed turn was: the model provider's, this service's, or
 *  neither: the turn's own machine did not answer, or answered and could not
 *  be set up to run it. */
export type ErrorKind = 'upstream' | 'internal' | 'computer_unreachable' | 'computer_not_ready';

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
