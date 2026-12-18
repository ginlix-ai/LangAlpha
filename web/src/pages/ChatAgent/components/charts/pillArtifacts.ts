/**
 * Artifact types drawn as a one-line pill rather than a full-width card.
 * Consecutive pills share a wrapping row; every other card keeps its own line.
 * A new pill-style card opts in by adding its type here.
 */
export const PILL_ARTIFACT_TYPES: ReadonlySet<string> = new Set(['message_delivery', 'thread_post']);

export function isPillArtifactType(type: unknown): boolean {
  return typeof type === 'string' && PILL_ARTIFACT_TYPES.has(type);
}

/** The row consecutive pills sit in; it wraps on narrow screens. */
export const PILL_ROW_CLASS = 'flex flex-wrap gap-3';
/** The same run in a bot's chat, where a send draws as a message: one under
 *  the other. */
export const SENT_COLUMN_CLASS = 'flex flex-col gap-3';
