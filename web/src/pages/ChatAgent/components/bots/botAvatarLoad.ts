import { withCopy } from '@/i18n';
import { importAgain } from '@/lib/importAgain';

/** The avatar's drawing, loaded apart from the entry (see `BotAvatar`) and
 *  asked again after a failure, so a failed preload does not outlast it
 *  (lib/importAgain.ts). */
export const loadBotAvatarView = withCopy(importAgain(() => import('./BotAvatarView')), ['bots']);

/** Fetches the drawing ahead of the first avatar. */
export function preloadBotAvatar(): void {
  // The lazy boundary retries a failed preload when the avatar mounts.
  void loadBotAvatarView().catch(() => {});
}

/** A row or card that wakes the avatars in it, where the nearest interactive
 *  ancestor is not the whole row (the sidebar's, whose buttons sit beside its
 *  main one). Kept here, apart from the drawing, so a row on first paint can
 *  name it without loading the drawing. */
export const BOT_WAKE_ATTR = 'data-bot-wake';
