/**
 * The bots of one group chat, as its screen needs them: those the composer
 * offers under `@` (the chat's own, then the person's others, which join the
 * chat as the message is sent), and whose bot is whose for its messages and
 * their cards. A person who may not use bots there is offered none they can
 * call, and none to bring.
 */
import { useMemo } from 'react';
import { useChatBots } from '@/hooks/useBotSeats';
import { useBots } from '@/hooks/useBots';
import { ownerFace } from '@/hooks/useBotOwnerFaces';
import { useUser } from '@/hooks/useUser';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { Bot, SeatedBot, ThreadPost } from '@/types/bots';
import type { SharedThreadView } from '../../session/sharedThread';
import type { BotOwnerFace } from '../bots/OwnedBotAvatar';
import { chatBotDirectory, type ChatBotDirectory } from '../threadPosts/chatBots';

/** A bot in the chat as the composer offers it: the person's own is callable
 *  only while they may call bots (`canAct`). `face` is its owner's picture,
 *  for the badge that tells two people's bots apart. */
function mentionBotOf(bot: SeatedBot, canAct: boolean, face: BotOwnerFace | null = null): MentionBot {
  return {
    bot_id: bot.bot_id,
    name: bot.name,
    handle: bot.handle,
    ownerName: bot.owner.name,
    owner: face,
    mine: bot.mine && canAct,
    yours: bot.mine,
    avatar: bot.avatar,
  };
}

/** One of the person's bots not in the chat, as the composer offers it: it
 *  joins the chat when the message that calls it is sent. */
function joiningBotOf(bot: Bot, ownerName: string | null): MentionBot {
  return { bot_id: bot.bot_id, name: bot.name, handle: bot.handle, ownerName, mine: true, yours: true, joins: true, avatar: bot.settings?.avatar };
}

const NO_BOTS: MentionBot[] = [];

interface GroupChatBots {
  /** The bots the composer offers; empty for someone who may not call one. */
  mentionBots: readonly MentionBot[];
  /** Whose bot is whose here. */
  directory: ChatBotDirectory;
  /** The person may call a bot here now. */
  canCall: boolean;
  /** Bots that can be called in the chat, anyone's. */
  count: number;
}

export function useGroupChatBots({ workspaceId, threadId, posts, people }: {
  workspaceId: string;
  threadId: string;
  posts: readonly ThreadPost[];
  /** The chat's people, whose faces mark whose bot is whose. */
  people: SharedThreadView | undefined;
}): GroupChatBots {
  const { user } = useUser();
  const chat = useChatBots(workspaceId, threadId, { shared: true });
  const canCall = chat.access.act && chat.switchOn;
  const me = user?.name ?? null;
  const { data: myBots } = useBots();
  const mentionBots = useMemo(() => {
    if (!canCall) return NO_BOTS;
    const face = (bot: SeatedBot): BotOwnerFace => ownerFace(people, bot.owner.user_id) ?? { name: bot.owner.name, avatarUrl: null };
    const all = [...chat.here.map((bot) => mentionBotOf(bot, true, face(bot))), ...chat.others.map((bot) => joiningBotOf(bot, me))];
    return all.length ? all : NO_BOTS;
  }, [canCall, chat.here, chat.others, me, people]);
  const meId = user?.user_id ?? null;
  const seatedRead = !chat.isPending && !chat.isError;
  const directory = useMemo(
    () => chatBotDirectory({ seated: chat.here, seatedRead, posts, mine: myBots, meId }),
    [chat.here, seatedRead, posts, myBots, meId],
  );
  return { mentionBots, directory, canCall, count: chat.switchOn ? chat.here.length : 0 };
}
