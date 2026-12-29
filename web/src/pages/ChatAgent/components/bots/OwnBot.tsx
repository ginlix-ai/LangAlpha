/** One of the person's bots where only its `@handle` is at hand: in a draft and in a message they sent. */
import { useOwnBots } from '@/hooks/useBots';
import { threadPath } from '../../utils/chatRoutes';
import { ThreadLinkChip } from '../ThreadLinkChip';
import { BotAvatar } from './BotAvatar';

const SIZE = 15;

const useOwnBot = (handle: string) => useOwnBots().find((bot) => bot.handle === handle);

export function OwnBotAvatar({ handle, name }: { handle: string; name: string }) {
  return <BotAvatar name={name} size={SIZE} look={useOwnBot(handle)?.settings.avatar} />;
}

/** The chip the draft drew, which opens the bot's chat. A handle that names no bot of theirs stays the tinted word. */
export function OwnBotChip({ token }: { token: string }) {
  const bot = useOwnBot(token.slice(1));
  if (!bot?.thread_id) return <span className="draft-token">{token}</span>;
  return (
    <ThreadLinkChip
      threadId={bot.thread_id}
      workspaceId={bot.thread_workspace_id ?? undefined}
      route={threadPath(bot.thread_id)}
      pasted={false}
      plain={false}
      mark={<BotAvatar name={bot.name} size={SIZE} look={bot.settings.avatar} />}
    >
      {bot.name}
    </ThreadLinkChip>
  );
}
