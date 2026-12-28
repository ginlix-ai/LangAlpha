/**
 * The bots of one group chat, as its screen needs them: those the composer
 * offers under `@` (the chat's own, then the person's others, which join the
 * chat as the message is sent), and whose bot is whose for its messages and
 * their cards. A person who may not use bots of their own is offered only
 * others' that their owners let them call, and none to bring.
 */
import { useMemo } from 'react';
import { useChatBots } from '@/hooks/useBotSeats';
import { useBots } from '@/hooks/useBots';
import { ownerFace } from '@/hooks/useBotOwnerFaces';
import { useUser } from '@/hooks/useUser';
import { toldApart, type MentionBot } from '@/components/ui/chat-input.botMentions';
import type { Bot, SeatedBot, ThreadPost } from '@/types/bots';
import type { SharedThreadView } from '../../session/sharedThread';
import type { BotOwnerFace } from '../bots/OwnedBotAvatar';
import { chatBotDirectory, type ChatBotDirectory } from '../threadPosts/chatBots';

/** Whether the person may call a bot in the chat: their own while they may
 *  use bots (`canAct`), another's while its owner lets others call it, a
 *  workspace's while the server finds this chat may reach it. An older
 *  server sends no `callable`, and lets nobody call another's. */
const callable = (bot: SeatedBot, canAct: boolean) => (bot.mine ? canAct : bot.callable === true);

/** A bot in the chat as the composer offers it. `face` is its owner's
 *  picture, for the badge that tells two people's bots apart. */
function mentionBotOf(bot: SeatedBot, canAct: boolean, face: BotOwnerFace | null = null): MentionBot {
  return {
    bot_id: bot.bot_id,
    name: bot.name,
    handle: bot.handle,
    ownerName: bot.owner.name ?? bot.home_workspace?.name ?? null,
    ...(bot.kind ? { kind: bot.kind } : {}),
    ownerId: bot.owner.user_id,
    ...(bot.home_workspace ? { homeWorkspace: bot.home_workspace } : {}),
    ...(bot.unavailable ? { unavailable: bot.unavailable } : {}),
    ...(bot.denied_by ? { deniedBy: bot.denied_by } : {}),
    owner: face,
    mine: callable(bot, canAct),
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
  const canAct = chat.access.act;
  // The members' bots switch keeps people's bots out; a workspace's bots are
  // the workspace's own, offered either way, greyed with why where this chat
  // may not reach one.
  const offered = useMemo(
    () => (chat.switchOn ? chat.here : chat.here.filter((bot) => bot.kind === 'workspace')),
    [chat.switchOn, chat.here],
  );
  const canCall = (chat.switchOn && canAct) || offered.some((bot) => callable(bot, false));
  const shown = canCall || offered.some((bot) => bot.kind === 'workspace');
  const me = user?.name ?? null;
  const { data: myBots } = useBots();
  const mentionBots = useMemo(() => {
    if (!shown) return NO_BOTS;
    // A workspace's bot is held by nobody in the chat: its badge is its workspace's.
    const face = (bot: SeatedBot): BotOwnerFace => ownerFace(people, bot.owner.user_id)
      ?? { name: bot.owner.name ?? bot.home_workspace?.name ?? null, avatarUrl: null };
    // Without bots of their own, the person's seated ones are not offered.
    const here = canAct ? offered : offered.filter((bot) => !bot.mine);
    const all = [...here.map((bot) => mentionBotOf(bot, canAct, face(bot))), ...chat.others.map((bot) => joiningBotOf(bot, me))];
    return all.length ? toldApart(all) : NO_BOTS;
  }, [shown, canAct, offered, chat.others, me, people]);
  const meId = user?.user_id ?? null;
  const seatedRead = !chat.isPending && !chat.isError;
  const directory = useMemo(
    () => chatBotDirectory({ seated: chat.here, seatedRead, posts, mine: myBots, meId }),
    [chat.here, seatedRead, posts, myBots, meId],
  );
  return { mentionBots, directory, canCall, count: offered.length };
}
