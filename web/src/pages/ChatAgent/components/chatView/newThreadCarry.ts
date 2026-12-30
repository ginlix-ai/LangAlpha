import type { ThreadTuning } from '@/components/ui/chat-input.types';
import type { Speed } from '@/types/api';

/** What a new thread opened from this one keeps as its own: the composer's
 *  model and level, and this thread's subagents, effort and speed. */
export interface NewThreadCarry {
  model?: string;
  reasoningEffort?: string;
  speed?: Speed;
  subagentsAllowed?: boolean;
  reasoningEffortOverride?: string;
  speedOverride?: Speed;
}

/**
 * The carry of a thread opened the way a new chat's composer opens one. A
 * value this thread leaves unset is left out, so the new thread follows
 * Settings for it rather than a null the composer would not have sent.
 */
export function newThreadCarry(
  composer: { model?: string | null; reasoningEffort?: string | null; speed?: Speed | null } | null | undefined,
  subagents: { allowed?: boolean | null },
  tuning: ThreadTuning,
): NewThreadCarry {
  return {
    ...(composer?.model ? { model: composer.model } : {}),
    ...(composer?.reasoningEffort ? { reasoningEffort: composer.reasoningEffort } : {}),
    ...(composer?.speed ? { speed: composer.speed } : {}),
    ...(typeof subagents.allowed === 'boolean' ? { subagentsAllowed: subagents.allowed } : {}),
    ...(typeof tuning.reasoningEffort === 'string' ? { reasoningEffortOverride: tuning.reasoningEffort } : {}),
    ...(tuning.speed ? { speedOverride: tuning.speed } : {}),
  };
}
