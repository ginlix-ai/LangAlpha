import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useBots } from '@/hooks/useBots';
import { useFeatures } from '@/hooks/useFeatures';
import { conversationBotId } from '@/lib/bots';
import { threadDetailQuery } from '../../utils/threadQueries';
import type { Bot } from '@/types/bots';

/** The bot whose conversation a thread is. `bot` is absent until the bots
 *  list has it (a direct link, read before the list lands). */
export interface BotChat {
  botId: string;
  bot: Bot | undefined;
  /** The bot's name, or until its record lands its conversation's title,
   *  which the server keeps as the bot's name. */
  name: string;
}

export interface BotChatLookup {
  chat: BotChat | null;
  /** Whether the answer is final: the flags, and then the bots list or the
   *  thread's record, have been read. Until then `chat` is null for a thread
   *  that may yet turn out to be a bot's conversation. */
  settled: boolean;
}

/**
 * Whether a thread is a bot's conversation, and whether that is known yet.
 * A thread is one when the bots list names it as a bot's, or, before that
 * list lands, when the thread's own record says so. Until the flags are read
 * the record is believed, since a conversation exists only where the feature
 * has been on. Never one while the flags say the feature is off.
 */
export function useBotChatLookup(threadId: string | null | undefined): BotChatLookup {
  const { data: bots, enabled } = useBots();
  const flagsPending = useFeatures().isPending;
  const maybeOn = enabled || flagsPending;
  const live = threadId && threadId !== '__default__' ? threadId : null;
  const listed = enabled && live ? bots?.find((b) => b.thread_id === live) : undefined;
  // The list is the authority once it has landed; until then (or if it
  // failed), the thread's own record says. The chat view reads the same
  // record, so this is never a request of its own.
  const record = useQuery({ ...threadDetailQuery(live ?? ''), enabled: !!(maybeOn && live && !bots) });
  const thread = maybeOn && live && !bots ? record.data : undefined;
  const markedBotId = conversationBotId(thread) ?? null;
  const botId = maybeOn ? (listed?.bot_id ?? (bots ? null : markedBotId)) : null;
  const bot = listed ?? (botId ? bots?.find((b) => b.bot_id === botId) : undefined);
  const name = bot?.name ?? (typeof thread?.title === 'string' ? thread.title : '');
  const settled = !live || !maybeOn || !!bots || !!botId || record.isFetched;
  const chat = useMemo(() => (botId ? { botId, bot, name } : null), [botId, bot, name]);
  return { chat, settled };
}

/**
 * The one switch that draws a thread as a bot's chat: its header, its words
 * in bubbles, its composer's placeholder and its empty state all follow this.
 * Null for every other thread (see useBotChatLookup).
 */
export function useBotChat(threadId: string | null | undefined): BotChat | null {
  return useBotChatLookup(threadId).chat;
}
