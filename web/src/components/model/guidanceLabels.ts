import type { GuidanceLevel } from '@/lib/modelTuning';

/**
 * Wire values stay `lean`/`detailed`; the UI says Concise/Thorough.
 *
 * The setting shapes how much scaffolding the system prompt carries, and
 * "detailed" on a control next to the composer reads as a promise about reply
 * length — which it is not.
 */
export const GUIDANCE_LABELS: Record<GuidanceLevel, string> = {
  lean: 'settings:modelTuning.guidanceLean',
  detailed: 'settings:modelTuning.guidanceDetailed',
};
