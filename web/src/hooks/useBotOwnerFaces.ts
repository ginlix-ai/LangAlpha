/**
 * The faces of a shared workspace's people, for the badge that tells whose a
 * bot is (`OwnedBotAvatar`), read from the shared thread's own view: the one
 * place a shared workspace's people are read by id.
 */
import { use, useMemo } from 'react';
import type { BotOwnerFace } from '@/pages/ChatAgent/components/bots/OwnedBotAvatar';
import { SharedThreadContext } from '@/pages/ChatAgent/components/messageList/SharedThreadContext';
import type { SharedThreadView } from '@/pages/ChatAgent/session/sharedThread';

/** A person's face as the view has it, or undefined for someone it does not know. */
export function ownerFace(view: SharedThreadView | undefined, userId: string): BotOwnerFace | undefined {
  if (!view || !(userId in view.names)) return undefined;
  return { name: view.names[userId], email: view.emails?.[userId] ?? null, avatarUrl: view.avatars[userId] ?? null };
}

/** The faces of the view around the caller, by user id. */
export function useBotOwnerFaces(): { get: (userId: string) => BotOwnerFace | undefined } {
  const view = use(SharedThreadContext);
  return useMemo(() => ({ get: (userId: string) => ownerFace(view, userId) }), [view]);
}
