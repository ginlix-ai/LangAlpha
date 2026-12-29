import { clientOs } from '@/lib/clientOs';
import type { TFn } from '@/lib/elapsed';

/** The keys that queue what is written for the next turn, while one runs. */
export const queueShortcutLabel = () => (clientOs() === 'mac' ? '⌥↵' : 'Alt+Enter');

/**
 * What the composer says while empty, by the thread's state. In a bot's chat
 * the idle and the running words name the bot; undefined leaves the input its
 * own default, which knows a shared workspace has no skills.
 */
export function composerPlaceholder(
  { stopped, running, awaitingAnswer, subagentsRunning, botName, queueKeys }: {
    stopped: boolean;
    running: boolean;
    awaitingAnswer: boolean;
    subagentsRunning: boolean;
    botName: string | null;
    /** Null where no keyboard has them (a phone). */
    queueKeys: string | null;
  },
  t: TFn,
): string | undefined {
  if (stopped && !running && !awaitingAnswer) return t('chatView:chat.placeholderStopped');
  if (running && queueKeys) {
    return botName
      ? t('bots:chat.placeholderLoadingKeys', { name: botName, keys: queueKeys })
      : t('chatView:chat.placeholderLoadingKeys', { keys: queueKeys });
  }
  if (running) return botName ? t('bots:chat.placeholderLoading', { name: botName }) : t('chatView:chat.placeholderLoading');
  if (subagentsRunning) return t('chatView:chat.placeholderSubagentsRunning');
  if (botName) return t('bots:chat.placeholder', { name: botName });
  return undefined;
}
