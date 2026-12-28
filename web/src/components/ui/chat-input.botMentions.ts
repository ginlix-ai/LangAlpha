/**
 * Bots in a group chat's composer. Under `@`: the bots in this chat, where
 * the person's own can be called, and so can anyone else's whose owner lets
 * others call it and a workspace's this chat may reach, the rest shown and
 * not callable, a workspace's with why; then the person's other
 * bots, which join the chat when the message is sent, a
 * few at a time, since a person may have many. A called bot is a word of the
 * draft, `@handle` or its own form of a shared one (`toldApart`), so it lasts
 * as long as that word does: a draft kept, given back or typed by hand calls
 * the bot the same way. A message calls up
 * to `CALLS_MAX` bots, each answering on its own: once the draft calls that
 * many, the others are shown and cannot be picked.
 */
import { escapeToken } from './chat-input.quoteTokens';
import type { BotOwnerFace } from '@/pages/ChatAgent/components/bots/OwnedBotAvatar';
import type { RuleSetter } from '@/types/api';
import type { BotOwnerKind, BotUnavailable, HomeWorkspace, StoredBotLook } from '@/types/bots';

/** A bot the composer can offer, as the thread's workspace seats it. */
export interface MentionBot {
  bot_id: string;
  name: string;
  handle: string;
  /** Who owns it, a person or, for a workspace's bot (`kind`), the
   *  workspace; null while unknown. */
  ownerName: string | null;
  /** Whose kind of bot it is; absent is a person's. */
  kind?: BotOwnerKind;
  /** The account that holds it, as the chat's list names it: its person's,
   *  or for a workspace's, the account that holds the workspace. Absent for
   *  the writer's own bots that join with the message. */
  ownerId?: string;
  /** For a workspace's bot, the workspace it lives in. */
  homeWorkspace?: HomeWorkspace | null;
  /** For a workspace's bot this chat may not reach, why. */
  unavailable?: BotUnavailable | null;
  /** Who keeps people from calling each other's bots here, for a person's
   *  bot the writer may not call; absent when that is its owner's choice. */
  deniedBy?: RuleSetter;
  /** Its owner's picture, for the badge on a bot in this chat; absent for
   *  the person's other bots, which are all theirs. */
  owner?: BotOwnerFace | null;
  /** The person writing may call it: their own, another's whose owner lets
   *  others call it, or a workspace's this chat may reach. */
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
  /** The word after `@` that calls it in a draft, where another bot the
   *  person may call has its handle (`toldApart`); absent is the handle. */
  word?: string;
}

/** The bots one message calls at most, as the server takes them. */
export const CALLS_MAX = 5;

/** Why a bot in the menu cannot be picked: another person's whose owner has
 *  not let others call it or that a rule keeps closed (`deniedBy`), a
 *  workspace's this chat may not reach (its `unavailable` says why), or the
 *  draft already calls as many bots as a message takes. */
export type BotRowBlock = 'others' | 'unavailable' | 'callsFull';

/** Why a bot the person may not call is closed to them. */
const notCallable = (bot: MentionBot): BotRowBlock => (bot.kind === 'workspace' ? 'unavailable' : 'others');

export interface BotRow {
  bot: MentionBot;
  blocked: BotRowBlock | null;
}

/** What the menu lists for what is typed after `@`. */
export interface BotMenu {
  /** The bots in this chat, the person's own first, then those they may
   *  call. */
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
export function mentionBotMenu(bots: readonly MentionBot[], query: string, called: readonly MentionBot[]): BotMenu {
  if (!bots.length) return EMPTY_MENU;
  const q = query.toLowerCase();
  const matches = (bot: MentionBot) => (bot.word ?? bot.handle).toLowerCase().includes(q) || bot.name.toLowerCase().includes(q);
  // A bot the draft calls already stays open: picking it again calls it once.
  const full = called.length >= CALLS_MAX;
  const row = (bot: MentionBot): BotRow => ({
    bot,
    blocked: !bot.mine ? notCallable(bot) : full && !called.some((c) => c.bot_id === bot.bot_id) ? 'callsFull' : null,
  });
  const here = bots
    .filter((bot) => !bot.joins && matches(bot))
    .sort((a, b) => Number(!!b.yours) - Number(!!a.yours) || Number(b.mine) - Number(a.mine) || byName(a, b))
    .slice(0, MAX_HERE)
    .map(row);
  const found = bots.filter((bot) => bot.joins && matches(bot)).sort(byName);
  const others = found.slice(0, q ? OTHERS_FOUND : OTHERS_SHOWN).map(row);
  const moreOf = found.length > others.length ? bots.filter((bot) => bot.yours).length : null;
  return { here, others, moreOf };
}

/** The menu's bot rows in the order its one index runs over them. */
export const menuRows = (menu: BotMenu): BotRow[] => (menu.others.length ? [...menu.here, ...menu.others] : menu.here);

/** What the draft writes to call the bot. */
export const botToken = (bot: Pick<MentionBot, 'handle' | 'word'>): string => `@${bot.word ?? bot.handle}`;

const ownFirst = (bots: readonly MentionBot[]) => {
  const callable = bots.filter((bot) => bot.mine);
  return [...callable.filter((b) => b.yours), ...callable.filter((b) => !b.yours)];
};

/** `bots` with a word of its own for each the person may call. A handle is
 *  one owner's, so two people's bots, or a person's and a workspace's, may
 *  share it: the person's own keeps it, else the first listed, and the others
 *  add whose they are (`@sage.Research`), which no handle can hold. */
export function toldApart(bots: readonly MentionBot[]): readonly MentionBot[] {
  const taken = new Set<string>();
  const words = new Map<string, string>();
  for (const bot of ownFirst(bots)) {
    if (taken.has(bot.handle)) {
      const id = bot.bot_id.slice(0, 8);
      const whose = (bot.homeWorkspace?.name ?? bot.ownerName ?? '').trim().replace(/\s+/g, '-');
      const word = [whose, whose && `${whose}-${id}`, id, bot.bot_id].filter(Boolean)
        .map((end) => `${bot.handle}.${end}`).find((w) => !taken.has(w));
      if (word) words.set(bot.bot_id, word);
    }
    taken.add(words.get(bot.bot_id) ?? bot.handle);
  }
  return words.size ? bots.map((bot) => (words.has(bot.bot_id) ? { ...bot, word: words.get(bot.bot_id) } : bot)) : bots;
}

/** The bots the draft calls: those the person may call whose `@` word is in
 *  it as a word, in the order it first names them, the first `CALLS_MAX` of
 *  them. Another person's handle they may not call is plain text, and so is
 *  one past the limit. */
export function botsInDraft(text: string, bots: readonly MentionBot[]): MentionBot[] {
  const found: { bot: MentionBot; at: number }[] = [];
  const taken = new Set<string>();
  for (const bot of ownFirst(bots)) {
    const token = botToken(bot);
    if (taken.has(token)) continue;
    const at = text.search(new RegExp(`(?<=^|\\s)${escapeToken(token)}(?=\\s|$)`));
    if (at >= 0) {
      found.push({ bot, at });
      taken.add(token);
    }
  }
  return found.sort((a, b) => a.at - b.at).slice(0, CALLS_MAX).map(({ bot }) => bot);
}

/** The draft with words changed, `moves` from each old token to its new one,
 *  all at once since two may trade. `at` gives where a caret stands after. */
export function reworded(text: string, moves: ReadonlyMap<string, string>): { text: string; at: (pos: number) => number } {
  const edits: { end: number; by: number }[] = [];
  const next = text.replace(/(?<=^|\s)@\S+/g, (word: string, start: number) => {
    const to = moves.get(word);
    if (to === undefined) return word;
    edits.push({ end: start + word.length, by: to.length - word.length });
    return to;
  });
  return { text: next, at: (pos) => edits.reduce((now, e) => (pos >= e.end ? now + e.by : now), pos) };
}

/** The post's text: the draft without each called bot's word and the space
 *  after it, since the post names its bots apart (`to_bots`). Empty when the
 *  draft held nothing else. */
export function postText(text: string, bots: readonly Pick<MentionBot, 'handle' | 'word'>[]): string {
  let words = text;
  for (const bot of bots) words = words.replace(new RegExp(`(?<=^|\\s)${escapeToken(botToken(bot))}(?:[ \\t]+|(?=\\s|$))`, 'g'), '');
  return words.trim();
}
