import type { TFn } from '@/lib/elapsed';

/**
 * What the composer says while empty, by the thread's state. In a bot's chat
 * the idle and the running words name the bot; undefined leaves the input its
 * own default, which knows a shared workspace has no skills.
 */
export function composerPlaceholder(
  { stopped, running, awaitingAnswer, subagentsRunning, botName }: {
    stopped: boolean;
    running: boolean;
    awaitingAnswer: boolean;
    subagentsRunning: boolean;
    botName: string | null;
  },
  t: TFn,
): string | undefined {
  if (stopped && !running && !awaitingAnswer) return t('chatView:chat.placeholderStopped');
  if (running) return botName ? t('bots:chat.placeholderLoading', { name: botName }) : t('chatView:chat.placeholderLoading');
  if (subagentsRunning) return t('chatView:chat.placeholderSubagentsRunning');
  if (botName) return t('bots:chat.placeholder', { name: botName });
  return undefined;
}
