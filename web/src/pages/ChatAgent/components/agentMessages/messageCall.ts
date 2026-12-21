/**
 * What a `message_agent` call says about the message it sent, read once for
 * the sender's slip and the Status panel's Linked section. Pure.
 *
 * The call's artifact (`{thread_id, status, reason, message_id, title,
 * workspace_name, home, bot}`) is the server's account, which the model never
 * reads; its content is the line the model reads. A call from before the
 * artifact, or one whose tool errored, is read from what it has. Its
 * arguments are `target` and `text`, and were `to` and `message` in threads
 * saved before the rename, which keep them.
 */
import type { AgentMessageBot } from '@/types/chat';
import { readMessageBot } from './messageBot';

/** The tool one thread's agent messages another's with, drawn as a slip. */
export const MESSAGE_AGENT_TOOL = 'message_agent';

/** Why a message was not sent, as the artifact names it. */
export type NotSentReason =
  | 'bad_target' | 'self' | 'not_found' | 'archived' | 'other_computer' | 'analyst_thread' | 'loop_limit'
  | 'report_back_cap_thread' | 'report_back_cap_user' | 'failed' | 'teammate_call';

const REASONS: ReadonlySet<string> = new Set<NotSentReason>([
  'bad_target', 'self', 'not_found', 'archived', 'other_computer', 'analyst_thread', 'loop_limit',
  'report_back_cap_thread', 'report_back_cap_user', 'failed', 'teammate_call',
]);

/** Reasons that name no conversation the reader could open. */
const NOTHING_TO_OPEN: ReadonlySet<NotSentReason> = new Set(['bad_target', 'self', 'not_found', 'archived']);

export type MessageCallStatus = 'sending' | 'sent' | 'not_sent';

export interface MessageCall {
  status: MessageCallStatus;
  /** Set on a message not sent, when the server said why. */
  reason: NotSentReason | null;
  /** The send's id, set when it went; the receiver's row and the
   *  as-report read name it by this. */
  messageId: string | null;
  /** The thread it went to, or was meant for: the server's, else read off its target. */
  threadId: string | null;
  /** The target's title, when the server read it. */
  title: string | null;
  /** The target's workspace; null for Home or when unknown. */
  workspaceName: string | null;
  /** The target is a Home (Chief of Staff) thread. */
  home: boolean;
  /** The bot whose conversation the target is, when the server said. */
  bot: AgentMessageBot | null;
  /** What the agent wrote; empty in a share, which blanks it. */
  text: string;
  /** Whether the slip may open the target. */
  opens: boolean;
}

/** What the reading needs of a call's record, live or replayed. */
export interface MessageCallRecord {
  toolCall?: { args?: Record<string, unknown> } | null;
  toolCallResult?: { content?: unknown; artifact?: unknown; status?: string } | null;
  isInProgress?: boolean;
  isFailed?: boolean;
}

/** A thread link anywhere in a target, as the server's `_LINK` reads one
 *  (src/tools/agent_messages/target.py). */
const THREAD_LINK = /\/chat\/t\/([0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12})(?![0-9a-f-])/i;

/** `text` less any of `chars` at either end, as Python's `str.strip(chars)`. */
function stripEnds(text: string, chars: string): string {
  let start = 0;
  let end = text.length;
  while (start < end && chars.includes(text[start])) start += 1;
  while (end > start && chars.includes(text[end - 1])) end -= 1;
  return text.slice(start, end);
}

/** A uuid as Python's `uuid.UUID` takes one: braces, `urn:uuid:` and hyphens
 *  aside, 32 hex digits; in its canonical form, or null. */
function canonicalUuid(text: string): string | null {
  const hex = stripEnds(text.replaceAll('urn:', '').replaceAll('uuid:', ''), '{}').replaceAll('-', '');
  if (!/^[0-9a-f]{32}$/i.test(hex)) return null;
  const h = hex.toLowerCase();
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

/** The thread a target names, in the server's order (`parse_thread_target`): a
 *  link holding `/chat/t/<id>` anywhere in it, else the whole of it as an id. */
export function threadOfTarget(to: unknown): string | null {
  if (typeof to !== 'string') return null;
  const text = stripEnds(to.trim(), '<>').trim();
  if (!text) return null;
  return canonicalUuid(THREAD_LINK.exec(text)?.[1] ?? text);
}

const str = (value: unknown): string | null => (typeof value === 'string' && value ? value : null);

function artifactOf(proc: MessageCallRecord): Record<string, unknown> | null {
  const artifact = proc.toolCallResult?.artifact;
  return artifact && typeof artifact === 'object' && !Array.isArray(artifact) ? (artifact as Record<string, unknown>) : null;
}

export function readMessageCall(proc: MessageCallRecord): MessageCall {
  const args = proc.toolCall?.args ?? {};
  const written = args.text ?? args.message;
  const text = typeof written === 'string' ? written : '';
  const artifact = artifactOf(proc);
  const result = proc.toolCallResult;
  let status: MessageCallStatus;
  let reason: NotSentReason | null = null;
  if (artifact?.status === 'sent' || artifact?.status === 'not_sent') {
    status = artifact.status;
    if (status === 'not_sent' && typeof artifact.reason === 'string' && REASONS.has(artifact.reason)) {
      reason = artifact.reason as NotSentReason;
    }
  } else if (proc.isInProgress) {
    status = 'sending';
  } else if (result && result.status !== 'error' && !proc.isFailed && typeof result.content === 'string') {
    // A call from before the artifact: its line says which.
    status = result.content.startsWith('Sent') ? 'sent' : 'not_sent';
  } else {
    status = 'not_sent';
    if (result?.status === 'error' || proc.isFailed) reason = 'failed';
  }
  const threadId = str(artifact?.thread_id) ?? threadOfTarget(args.target ?? args.to);
  return {
    status,
    reason,
    messageId: status === 'sent' ? str(artifact?.message_id) : null,
    threadId,
    title: str(artifact?.title),
    workspaceName: str(artifact?.workspace_name),
    home: artifact?.home === true,
    bot: readMessageBot(artifact?.bot),
    text,
    opens: !!threadId && !(reason && NOTHING_TO_OPEN.has(reason)),
  };
}
