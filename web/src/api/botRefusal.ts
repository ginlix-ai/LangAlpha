/**
 * How the bot endpoints refuse a create or a save that belongs to one field,
 * read off the error for the control that holds it.
 */
import { apiErrorDetailMessage, apiErrorObject, apiErrorStatus, apiValidationErrors } from '@/api/errors';

/** The fields a model or effort is refused under: the bot's create, and its
 *  conversation's save. */
const MODEL_FIELDS = new Set(['model', 'effort', 'llm_model', 'reasoning_effort']);

/** The server's words when it refused a bot's model or effort (a model it
 *  cannot run, a level it does not know), for the control that holds them;
 *  null for any other refusal. */
function modelRefusal(err: unknown): string | null {
  if (apiErrorObject(err)?.type === 'model_unavailable') return apiErrorDetailMessage(err);
  return apiValidationErrors(err).find((e) => e.field !== null && MODEL_FIELDS.has(e.field))?.message ?? null;
}

/** The refusals of a bot's workspace: one a bot living in a workspace cannot
 *  leave, one it needs, one that is gone. */
const WORKSPACE_REFUSALS = new Set(['workspace_fixed', 'workspace_required', 'workspace_not_found']);

/** A refusal of a create or a save that belongs to one field: a handle
 *  another bot holds, a model or effort the server cannot run, or a
 *  workspace it cannot take. Null for any other, which the form says as a
 *  whole. */
export type BotRefusal = { field: 'handle' } | { field: 'model' | 'workspace'; message: string };

export function botRefusal(err: unknown): BotRefusal | null {
  if (apiErrorStatus(err) === 409) return { field: 'handle' };
  const type = apiErrorObject(err)?.type;
  const workspace = typeof type === 'string' && WORKSPACE_REFUSALS.has(type) ? apiErrorDetailMessage(err) : null;
  if (workspace) return { field: 'workspace', message: workspace };
  const message = modelRefusal(err);
  return message ? { field: 'model', message } : null;
}
