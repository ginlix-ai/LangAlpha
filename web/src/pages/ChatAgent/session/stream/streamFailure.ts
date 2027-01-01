import { buildRateLimitError, RECONNECT_ACCOUNT_LINK, type StructuredError } from '@/utils/rateLimitError';
import { readUpstreamDetail } from '@/lib/upstreamFailure';
import { claudeCodeRefusal } from '@/lib/claudeCode';
import type { TurnRefusal } from '@/lib/turnRefusal';
import { PLAN_LIMIT_ERROR_TYPE } from '@/types/sse';
import type { SSEEvent } from '../types';

/**
 * The failure an `error` frame reports, as the server classified it: its
 * `error_kind` says whose fault it was (the model provider's, or this
 * service's, or neither: the turn's own machine could not run it), with the
 * status, hints and models an upstream failure carries.
 * Undefined for a frame the server did not classify. A Claude Code refusal
 * the app words reads in its words, in the user's language, and a Claude
 * plan's limit carries its window and reset for the card to word in the
 * reader's zone. The live stream
 * and a reload both read it, so a failed turn shows the same card either way.
 */
export function readStreamFailure(
  event: SSEEvent, message: string, refusal: TurnRefusal | null, workspaceId: string, t: (key: string, opts?: Record<string, unknown>) => string,
): StructuredError | undefined {
  if (event.type === 'claude_code_off') {
    const { link, messageKey, messageValues, planRefusal } = claudeCodeRefusal(event, workspaceId);
    if (planRefusal) return { message, planRefusal };
    const worded = messageKey ? t(messageKey, messageValues) : message;
    if (link) return { message: worded, links: [link] };
    if (messageKey) return { message: worded };
  }
  // A replayed frame names its run as `response_id`.
  const runId = typeof event.run_id === 'string' ? event.run_id
    : typeof event.response_id === 'string' ? event.response_id : undefined;
  // A rule kept the turn from running, or the account's suspension ended
  // it: nothing broke, and neither a retry nor a resend changes the answer.
  if (refusal?.kind === 'rule' || refusal?.kind === 'suspended') return { message, ruleStop: refusal, runId };
  // The words and links the same refusal has before the stream begins. Nothing
  // broke here either, so the turn says it as a limit, not as a failure.
  if (event.error_type === PLAN_LIMIT_ERROR_TYPE) {
    return { ...buildRateLimitError({ type: event.limit_type as string | undefined, message }, t), ruleStop: { kind: 'limit' }, runId };
  }
  const kind = event.error_kind;
  // Worded where it is drawn, from the code and the computer it was: the one
  // the frame names, else the workspace's.
  if (kind === 'computer_unreachable' || kind === 'computer_not_ready') {
    const text = (value: unknown) => (typeof value === 'string' && value ? value : undefined);
    return {
      message,
      kind,
      computer: {
        code: text(event.error_code),
        id: text(event.computer_id),
        name: text(event.computer_name),
      },
      runId,
    };
  }
  if (kind !== 'upstream' && kind !== 'internal') return undefined;
  // Models the resilience middleware tried this turn (primary + fallbacks).
  // Type-filtered defensively: the backend fields may be absent or partial.
  const attemptedModels = Array.isArray(event.attempted_models)
    ? (event.attempted_models as unknown[])
        .filter((m): m is Record<string, unknown> => !!m && typeof m === 'object')
        .map((m) => ({
          model: typeof m.model === 'string' ? m.model : '',
          error: typeof m.error === 'string' ? m.error : undefined,
          statusCode: typeof m.status_code === 'number'
            ? m.status_code
            : (m.status_code === null ? null : undefined),
          attempts: typeof m.attempts === 'number' ? m.attempts : undefined,
        }))
        .filter((m) => m.model)
    : undefined;
  // What only the provider's failure carries: an internal error gets none
  // even if a future server sends it.
  const upstream = kind === 'upstream' ? readUpstreamDetail(event) : {};
  return {
    message,
    kind,
    // The hint says the sign-in must be renewed; this is where.
    links: upstream.hints?.includes('reconnect_account') ? [RECONNECT_ACCOUNT_LINK] : undefined,
    statusCode: typeof event.status_code === 'number' ? event.status_code : undefined,
    ...upstream,
    // User-configured model + the full attempt list, so the display can show
    // a model-aware headline and an "Also tried" line.
    model: typeof event.model === 'string' ? event.model : undefined,
    attemptedModels: attemptedModels && attemptedModels.length > 0 ? attemptedModels : undefined,
    runId,
  };
}
