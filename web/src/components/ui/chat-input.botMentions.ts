/**
 * Bots in a group chat's composer. Under `@`: the bots in this chat, where
 * the person's own can be called and anyone else's is shown and cannot; then
 * the person's other bots, which join the chat when the message is sent, a
 * few at a time, since a person may have many. A called bot is a word of the
 * draft, `@handle`, so it lasts as long as that word does: a draft kept,
 * given back or typed by hand calls the bot the same way. One bot per
 * message: once the draft calls one, the others are shown and cannot be
 * picked.
 */
import { escapeToken } from './chat-input.quoteTokens';
import type { BotOwnerFace } from '@/pages/ChatAgent/components/bots/OwnedBotAvatar';
import type { StoredBotLook } from '@/types/bots';

/** A bot the composer can offer, as the thread's workspace seats it. */
export interface MentionBot {
  bot_id: string;
  name: string;
  handle: string;
  /** Who owns it; null while unknown. */
  ownerName: string | null;
  /** Its owner's picture, for the badge on a bot in this chat; absent for
   *  the person's other bots, which are all theirs. */
  owner?: BotOwnerFace | null;
  /** The person writing owns it, so may call it. */
  mine: boolean;
  /** The person writing owns it, whether or not they may call it now: their
   *  own carries no owner's badge. */
  yours?: boolean;
  /** Its look as its owner set it, as the server sends it; none draws one
   *  from its name. */
  avatar?: StoredBotLook;
  /** One of the person's bots that is not in this chat: calling it adds it
   *  to the chat as the message is sent. */
  joins?: boolean;
}

/** Why a bot in the menu cannot be picked: another person's, or the draft
 *  already calls a bot. */
export type BotRowBlock = 'others' | 'onePerMessage';

export interface BotRow {
  bot: MentionBot;
  blocked: BotRowBlock | null;
}

/** What the menu lists for what is typed after `@`. */
export interface BotMenu {
  /** The bots in this chat, the person's own first. */
  here: BotRow[];
  /** The person's bots that would join it. */
  others: BotRow[];
  /** How many bots the person has, while some of `others` that match are
   *  left out of the list; null while all of them show. */
  moreOf: number | null;
}

const MAX_HERE = 6;
/** The person's other bots shown before anything is typed, and once it is. */
const OTHERS_SHOWN = 3;
const OTHERS_FOUND = 5;

const EMPTY_MENU: BotMenu = { here: [], others: [], moreOf: null };

const byName = (a: MentionBot, b: MentionBot) => a.name.localeCompare(b.name);

/** The bots the menu lists for what is typed after `@`: matched on name or
 *  handle, in two groups, each a handful at most. */
export function mentionBotMenu(bots: readonly MentionBot[], query: string, called: MentionBot | null): BotMenu {
  if (!bots.length) return EMPTY_MENU;
  const q = query.toLowerCase();
  const matches = (bot: MentionBot) => bot.handle.toLowerCase().includes(q) || bot.name.toLowerCase().includes(q);
  const row = (bot: MentionBot): BotRow => ({
    bot,
    blocked: !bot.mine ? 'others' : called && called.bot_id !== bot.bot_id ? 'onePerMessage' : null,
  });
  const here = bots
    .filter((bot) => !bot.joins && matches(bot))
    .sort((a, b) => Number(b.mine) - Number(a.mine) || byName(a, b))
    .slice(0, MAX_HERE)
    .map(row);
  const found = bots.filter((bot) => bot.joins && matches(bot)).sort(byName);
  const others = found.slice(0, q ? OTHERS_FOUND : OTHERS_SHOWN).map(row);
  const moreOf = found.length > others.length ? bots.filter((bot) => bot.mine).length : null;
  return { here, others, moreOf };
}

/** The menu's bot rows in the order its one index runs over them. */
export const menuRows = (menu: BotMenu): BotRow[] => (menu.others.length ? [...menu.here, ...menu.others] : menu.here);

/** `@handle` as a word of its own, as the draft's tokens are read. */
function handlePattern(handle: string, flags = ''): RegExp {
  return new RegExp(`(?<=^|\\s)@${escapeToken(handle)}(?=\\s|$)`, flags);
}

export const botToken = (bot: Pick<MentionBot, 'handle'>): string => `@${bot.handle}`;

/** The bot the draft calls: the first of the person's own whose `@handle`
 *  is a word of it. Another person's handle is plain text. */
export function botInDraft(text: string, bots: readonly MentionBot[]): MentionBot | null {
  let first: { bot: MentionBot; at: number } | null = null;
  for (const bot of bots) {
    if (!bot.mine) continue;
    const at = text.search(handlePattern(bot.handle));
    if (at >= 0 && (!first || at < first.at)) first = { bot, at };
  }
  return first?.bot ?? null;
}

/** The post's text: the draft without the bot's word and the space after it,
 *  since the post names the bot apart (`to_bot`). Empty when the draft held
 *  nothing else. */
export function postText(text: string, bot: Pick<MentionBot, 'handle'>): string {
  return text.replace(new RegExp(`(?<=^|\\s)@${escapeToken(bot.handle)}(?:[ \\t]+|(?=\\s|$))`, 'g'), '').trim();
}
