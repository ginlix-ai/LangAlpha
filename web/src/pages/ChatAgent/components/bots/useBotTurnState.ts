import { useThreadFlags } from '@/lib/threadLifecycle/store';
import type { BotCharacterState } from '@/components/botCharacter/look';

/**
 * What a bot's character shows for its conversation, from the run state the
 * sidebar row's glyph reads (`ThreadStateMark`): working while its turn runs,
 * waiting while it waits on the person, idle otherwise.
 */
export function useBotTurnState(threadId: string | null | undefined): BotCharacterState {
  const { isRunning, needsInput } = useThreadFlags(threadId ?? '');
  if (!threadId) return 'idle';
  return isRunning ? 'working' : needsInput ? 'waiting' : 'idle';
}
