import type { StructuredError } from '@/utils/rateLimitError';
import { withoutStreamDrafts } from './toolCallChunks';

type MessageEnd = 'completed' | 'stopped' | 'failed' | 'paused' | 'disconnected';

/** Whether a bubble shows anything of its own. */
export function holdsContent(msg: { content?: unknown; contentSegments?: unknown }): boolean {
  return ((msg.contentSegments as unknown[] | undefined)?.length ?? 0) > 0 || !!msg.content;
}

/** Ending a client stream is not proof of server settlement. Only terminal
 * observations get a local clock; the server's completedAt, from the run's
 * `run_end`, a read of its times (runTimes.ts) or replay, wins over it. */
export function finalizeAssistantMessage<T extends object>(
  message: T,
  end: MessageEnd,
  observedAt = Date.now(),
): T & { isStreaming: false; completionObservedAt?: number } {
  const previous = 'completionObservedAt' in message ? message.completionObservedAt : undefined;
  const terminal = end === 'completed' || end === 'stopped' || end === 'failed';
  return withoutStreamDrafts({
    ...message,
    isStreaming: false,
    completionObservedAt: terminal
      ? typeof previous === 'number' ? previous : observedAt
      : undefined,
    ...(end === 'stopped' ? { stopped: true } : {}),
    ...(end === 'failed' ? { error: true } : {}),
  });
}

/** Settles a turn that failed. Whatever it streamed stays its reply, and the
 * failure rides apart from it as `structuredError`, the one card the bubble
 * draws for it, so no renderer has to guess which text is the error. A
 * failure shown somewhere else (an internal error's banner) passes none. */
export function failAssistantMessage<T extends object>(
  message: T,
  failure?: StructuredError | null,
  observedAt = Date.now(),
): T & { isStreaming: false; completionObservedAt?: number } {
  const failed = finalizeAssistantMessage(message, 'failed', observedAt);
  return failure ? { ...failed, structuredError: failure } : failed;
}
