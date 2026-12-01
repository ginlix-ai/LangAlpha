/**
 * The agent preferences the welcome flow asks for and Settings' Agent panel
 * edits, stored under `agent_preference`.
 */

/** How much work a question gets by default, which is most of the time and
 *  credits an answer costs: a quick answer with more on request, the agent's
 *  judgment, or full research before every answer. */
export const RESEARCH_DEPTHS = ['light', 'adaptive', 'thorough'] as const;
export type ResearchDepth = (typeof RESEARCH_DEPTHS)[number];

/** When the agent may come to the user unasked. */
export const PROACTIVITY = ['proactive', 'when_needed', 'on_request'] as const;
export type Proactivity = (typeof PROACTIVITY)[number];

/** Whether `value` is one of `values`, and so typed as one. */
export function isOneOf<T extends readonly string[]>(values: T, value: unknown): value is T[number] {
  return (values as readonly unknown[]).includes(value);
}
