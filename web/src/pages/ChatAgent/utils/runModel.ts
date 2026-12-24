import type { RunModel, TurnModel } from '@/types/chat';

/** Narrow a loose transcript field without cloning the model on every render. */
export function isTurnModel(value: unknown): value is TurnModel {
  return !!value && typeof value === 'object'
    && 'id' in value && typeof value.id === 'string' && !!value.id
    && (!('effort' in value) || value.effort === undefined || typeof value.effort === 'string');
}

export function readTurnModel(id: unknown, effort: unknown): TurnModel | undefined {
  if (typeof id !== 'string' || !id) return undefined;
  return typeof effort === 'string' && effort ? { id, effort } : { id };
}

/** A model as the wire carries it (`{id, provider, effort?}`) on a subagent
 *  run or a hand-off, or undefined for anything else. A run from before the
 *  server sent it has none, and an effort that is not a string is dropped
 *  rather than the model. */
export function parseRunModel(value: unknown): RunModel | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const { id, provider, effort } = value as { id?: unknown; provider?: unknown; effort?: unknown };
  const model = readTurnModel(id, effort);
  return model && typeof provider === 'string' && provider ? { ...model, provider } : undefined;
}
