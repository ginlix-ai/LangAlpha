import { use } from 'react';
import { useUser } from '@/hooks/useUser';
import { OwnedBotAvatar } from '../bots/OwnedBotAvatar';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import type { SpotMessage } from './postSpots';

/** A bot's answer in a spot, marked as its posts in the chat are: the viewer's own a solid disc, another's with its owner's badge. */
export function SpotBotMark({ message }: { message: SpotMessage }) {
  const view = use(SharedThreadContext);
  const { user } = useUser();
  const bot = message.bot;
  if (!bot) return null;
  const face = { name: view?.names[bot.owner_id] ?? null, avatarUrl: view?.avatars[bot.owner_id] ?? null };
  return <OwnedBotAvatar name={bot.name} owner={face} mine={!!user && user.user_id === bot.owner_id} size={18} />;
}
