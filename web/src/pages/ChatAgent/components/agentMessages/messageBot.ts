import type { TFn } from '@/lib/elapsed';
import { conversationBotOf } from '@/lib/bots';
import type { Bot, StoredBotLook } from '@/types/bots';
import type { AgentMessageBot } from '@/types/chat';
import type { AgentMessage } from '../messageList/messagePredicates';
import type { MessageCall } from './messageCall';
import { agentMessageSender } from './sender';

/** A bot on the other side of an agent message, as its rows draw it. */
export interface MessageBot extends Pick<AgentMessageBot, 'name' | 'handle'> {
  /** Its look from the bots list; absent draws the look seeded from the name. */
  look?: StoredBotLook;
}

export const str = (value: unknown): string | null => (typeof value === 'string' && value ? value : null);

/** A bot as the server names one (`AgentMessageBotWire`), or null. */
export function readMessageBot(value: unknown): AgentMessageBot | null {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  const bot = value as Record<string, unknown>;
  const botId = str(bot.bot_id);
  if (!botId) return null;
  return { botId, name: str(bot.name) ?? '', handle: str(bot.handle) ?? '' };
}

/**
 * The bot a message went to or came from, as the bots list has it now: the
 * one the message names (`given`), else the bot whose conversation
 * `threadId` is, for history saved before messages named their bot. What the
 * message saved when it went (`given`'s name and handle) stands only for a
 * bot the list no longer holds, so a renamed bot reads by its new name. Null
 * for any other thread.
 */
export function messageBotOf(
  bots: readonly Bot[] | undefined,
  threadId: string | null | undefined,
  given: AgentMessageBot | null | undefined,
): MessageBot | null {
  const listed = given ? bots?.find((bot) => bot.bot_id === given.botId) : conversationBotOf(bots, threadId);
  const name = listed?.name || given?.name || given?.handle;
  if (!name) return null;
  return { name, handle: listed?.handle || given?.handle || '', look: listed?.settings?.avatar };
}

/** Who sent a received message: its bot, if a bot's conversation sent it,
 *  and the name its caption gives the sender. */
export function messageSenderOf(
  bots: readonly Bot[] | undefined,
  provenance: AgentMessage,
  t: TFn,
): { bot: MessageBot | null; name: string } {
  const bot = messageBotOf(bots, provenance.threadId, provenance.senderBot);
  return { bot, name: agentMessageSender(provenance, t, bot) };
}

/** Whether `MessagePlace` has anything to say of a message's target. */
export function hasMessagePlace(call: MessageCall, bot: MessageBot | null): boolean {
  return bot ? !!bot.handle : call.home || !!call.workspaceName;
}
