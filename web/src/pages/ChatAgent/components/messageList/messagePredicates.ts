/**
 * Message classification shared by the transcript renderer and the turn-index
 * math. Steering bubbles are mid-turn injections with NO backend turn boundary
 * of their own, so every consumer must classify them identically — the edit
 * gate, the regenerate tail, and the turn projection each carried their own
 * inline `role === 'assistant' && !isSteering` check before this module.
 */
import type { MessageProvenance } from '@/types/chat';

/** The subset of message fields the predicates read. Structural so both the
 *  loose `MessageRecord` wire shape and the typed `ChatMessage` union fit. */
export interface MessageLike {
  role?: unknown;
  steering?: unknown;
  steeringDelivered?: unknown;
  isSteering?: unknown;
  queueError?: unknown;
}

/**
 * A user bubble that was injected into a RUNNING turn (queued or already
 * delivered as steering). It has no `/turns` checkpoint of its own, so an edit
 * fork would land on the NEXT turn and leave the original steering text in the
 * agent's context — the pencil is hidden for these and the hook refuses them.
 */
export function isSteeringUserMessage(message: MessageLike): boolean {
  if (message.role !== 'user') return false;
  return !!message.steeringDelivered || !!message.steering;
}

/**
 * The user message a turn starts from. A steer that failed to send is none
 * either: it was typed into the running turn and stays inside it.
 */
export function opensTurn(message: MessageLike): boolean {
  return message.role === 'user' && !isSteeringUserMessage(message) && !message.queueError;
}

/**
 * An assistant bubble that CONTINUES the turn its predecessor opened (the
 * agent resumed after consuming steering). It is not a turn of its own: the
 * turn index folds back to the bubble it continues, and regenerate re-runs the
 * whole turn from the opener's checkpoint.
 */
export function isSteeringContinuation(message: MessageLike): boolean {
  return message.role === 'assistant' && !!message.isSteering;
}

type AnalystReport = Extract<MessageProvenance, { kind: 'analyst_report' }>;
type TaskReport = Extract<MessageProvenance, { kind: 'task_report' }>;
type CommandReport = Extract<MessageProvenance, { kind: 'command_report' }>;
type AutomationStopped = Extract<MessageProvenance, { kind: 'automation_stopped' }>;
export type AgentMessage = Extract<MessageProvenance, { kind: 'agent_message' }>;
type Mention = Extract<MessageProvenance, { kind: 'mention' }>;
/** A message as the report predicates read it. */
export type ReportMessage = MessageLike & { provenance?: unknown };

/** The provenance a report-back's row carries. */
export type ReportProvenance = AnalystReport | TaskReport | CommandReport | AgentMessage | AutomationStopped | Mention;

/** The provenance kinds a report-back's row carries, drawn as a row of its
 *  own and never counted as a turn the user started: the reports, another
 *  agent's message, and an automation's stop notice. */
export function isReportKind(kind: unknown): boolean {
  return kind === 'analyst_report' || kind === 'task_report' || kind === 'command_report'
    || kind === 'agent_message' || kind === 'automation_stopped' || kind === 'mention';
}

function isReportProvenance(value: unknown): value is ReportProvenance {
  if (typeof value !== 'object' || value === null || !('kind' in value)) return false;
  return isReportKind(value.kind);
}

/** What a message's `provenance` field says, when it is a report-back's. */
export function reportOf(message: { provenance?: unknown }): ReportProvenance | null {
  return isReportProvenance(message.provenance) ? message.provenance : null;
}

/**
 * How a user message sits as a report-back: not at all (`null`), as a `line`
 * among the turn's work, or as a `box` that opens a turn of its own. The
 * turn's own message is written for the model, so a report is drawn as its
 * label alone, with no bubble, actions or minimap entry; it still opens its
 * turn like any user message. Another agent's message draws as the same
 * folded caption either way (`ReceivedMessageBox`): taken in by a run
 * already going it is a line, which sits flush under the report lines before
 * it and folds into a run of them (`steeredAgentMessage`); one that began its
 * own turn is a box, which opens that turn's request plan.
 */
export function reportShape(message: ReportMessage): 'line' | 'box' | null {
  if (message.role !== 'user') return null;
  const report = reportOf(message);
  if (!report) return null;
  // A bot's call from a shared thread is the person's words: boxed, however it arrived.
  if (report.kind === 'mention') return 'box';
  return report.kind === 'agent_message' && !message.steeringDelivered ? 'box' : 'line';
}

/** A report-back's row (`reportShape` is not null). */
export function isReportRow(message: ReportMessage): boolean {
  return reportShape(message) !== null;
}

/** Whether the person sent the turn `message` opens: an opener
 *  (`opensTurn`) that is no report-back's row. A turn the server posts opens
 *  with a report's row, a wakeup's notice or nothing at all. */
export function personOpens(message: ReportMessage): boolean {
  return opensTurn(message) && !isReportRow(message);
}

/** The message another agent sent, when a run already going took it in. */
export function steeredAgentMessage(message: ReportMessage): AgentMessage | null {
  const report = reportOf(message);
  return report?.kind === 'agent_message' && reportShape(message) === 'line' ? report : null;
}

/**
 * A compaction's or offload's notice (`NotificationSegment.context`). A turn
 * whose reply holds nothing else has not started work: whatever it summarized
 * came before the turn's message.
 */
export function isContextNotice(segment: { type?: unknown; context?: unknown }): boolean {
  return segment.type === 'notification' && segment.context === true;
}

/** How many context notices a message's segments open with. */
export function leadingContextNotices(segments: unknown): number {
  if (!Array.isArray(segments)) return 0;
  const n = segments.findIndex((segment) => !isContextNotice(segment));
  return n === -1 ? segments.length : n;
}

/**
 * The id Send now names for this bubble, or null where it offers none: only
 * the reader's own message still waiting in a running turn or task. In the
 * main transcript that is a steer the server queued (`steerAccepted`), not
 * one still on its way, parked for a compaction (`queued`), refused or
 * waiting behind a refusal, nor a held turn's opener; in a task's, an
 * instruction the server holds (`steerAccepted`) and the task has not yet
 * read (`isPending`), by the `inputId` it went out under.
 */
export function sendNowTarget(
  message: MessageLike & { requestKey?: unknown; inputId?: unknown; isPending?: unknown; steerAccepted?: unknown; queued?: unknown; unadmitted?: unknown },
  { isSubagentView, theirs, held, readOnly, running }: { isSubagentView?: boolean; theirs: boolean; held: boolean; readOnly?: boolean; running: boolean },
): string | null {
  if (message.role !== 'user' || theirs || held || readOnly || !running) return null;
  const id = isSubagentView ? message.inputId : message.requestKey;
  if (typeof id !== 'string' || !id) return null;
  if (isSubagentView) return message.isPending === true && message.steerAccepted === true ? id : null;
  const waiting = message.steering === true && message.steerAccepted === true && !message.steeringDelivered
    && !message.queued && !message.queueError && !message.unadmitted;
  return waiting ? id : null;
}
