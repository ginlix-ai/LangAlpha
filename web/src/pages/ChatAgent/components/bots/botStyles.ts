/**
 * The choices for how a bot works and how it replies, as i18n keys, and the
 * default of each. The New bot dialog and a bot's settings page each keep
 * their own control for them; only the table is one.
 */
import type { Bot, BotReplyStyle, BotWorkStyle } from '@/types/bots';

export interface BotStyleChoice<T extends string> {
  value: T;
  label: string;
  desc: string;
}

export const DEFAULT_WORK_STYLE: BotWorkStyle = 'hand_off';
export const DEFAULT_REPLY_STYLE: BotReplyStyle = 'messages';

export const BOT_WORK_STYLES: readonly BotStyleChoice<BotWorkStyle>[] = [
  { value: 'hand_off', label: 'bots:settings.workStyle.handOff', desc: 'bots:settings.workStyle.handOffDesc' },
  { value: 'in_chat', label: 'bots:settings.workStyle.inChat', desc: 'bots:settings.workStyle.inChatDesc' },
  { value: 'auto', label: 'bots:settings.workStyle.auto', desc: 'bots:settings.workStyle.autoDesc' },
];

export const BOT_REPLY_STYLES: readonly BotStyleChoice<BotReplyStyle>[] = [
  { value: 'messages', label: 'bots:settings.replyStyle.messages', desc: 'bots:settings.replyStyle.messagesDesc' },
  { value: 'one_answer', label: 'bots:settings.replyStyle.oneAnswer', desc: 'bots:settings.replyStyle.oneAnswerDesc' },
];

/** A bot's work style, the default where it has none set. */
export function botWorkStyle(bot: Pick<Bot, 'settings'>): BotWorkStyle {
  return bot.settings.work_style ?? DEFAULT_WORK_STYLE;
}

/** A bot's reply style, the default where it has none set. */
export function botReplyStyle(bot: Pick<Bot, 'settings'>): BotReplyStyle {
  return bot.settings.reply_style ?? DEFAULT_REPLY_STYLE;
}
