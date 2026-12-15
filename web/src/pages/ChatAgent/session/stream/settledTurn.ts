import type { MessageRecord } from '../../hooks/utils/types';
import { isTurnModel, readTurnModel } from '../../utils/runModel';
import type { SSEEvent } from '../types';

/** A steer or reconnect can split the reply. Apply the reply's stamps
 *  to all its bubbles together, including any hidden by the split. */
export function stampReplyTurn(messages: MessageRecord[], bubbleId: string, event: SSEEvent): MessageRecord[] {
  const bubble = messages.find((m) => m.id === bubbleId);
  if (!bubble) return messages;
  const turn = bubble.turnIndex;
  const model = readTurnModel(event.reply_model?.id, event.reply_model?.effort);
  const images = event.images && Object.keys(event.images).length ? event.images : undefined;
  const postedNothing = event.posted_nothing;
  let changed = false;
  const next = messages.map((m) => {
    if (m.role !== 'assistant') return m;
    if (m.id !== bubbleId && (turn === undefined || m.turnIndex !== turn)) return m;
    const newModel = event.reply_model === null
      ? !!m.turnModel
      : model && !(isTurnModel(m.turnModel) && m.turnModel.id === model.id && m.turnModel.effort === model.effort);
    const verdict = typeof postedNothing === 'boolean' && m.postedNothing !== postedNothing;
    if (!newModel && !verdict && !images) return m;
    changed = true;
    return {
      ...m,
      ...(newModel && { turnModel: model }),
      ...(verdict && { postedNothing }),
      ...(images && { capturedImages: { ...(m.capturedImages as Record<string, string> | undefined), ...images } }),
    };
  });
  return changed ? next : messages;
}
