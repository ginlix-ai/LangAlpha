import { use } from 'react';
import { useUser } from '@/hooks/useUser';
import { OwnedBotAvatar } from '../bots/OwnedBotAvatar';
import { SharedThreadContext } from '../messageList/SharedThreadContext';
import { ChatBotsContext, currentRef } from '../threadPosts/chatBots';
import type { SpotMessage } from './postSpots';

/** A bot's answer in a spot, marked as its posts in the chat are: the viewer's own alone, another's with its owner's badge. */
export function SpotBotMark({ message }: { message: SpotMessage }) {
  const view = use(SharedThreadContext);
  const dir = use(ChatBotsContext);
  const { user } = useUser();
  const bot = message.bot;
  const mine = !!bot && !!user && user.user_id === bot.owner_id;
  if (!bot) return null;
  const face = { name: view?.names[bot.owner_id] ?? null, avatarUrl: view?.avatars[bot.owner_id] ?? null };
  const now = currentRef(dir, { botId: bot.bot_id, name: bot.name, handle: '', owner: { userId: bot.owner_id, name: null }, avatar: message.post.author.bot_avatar });
  return <OwnedBotAvatar name={now.name || bot.name} owner={face} mine={mine} size={18} look={now.avatar} />;
}
