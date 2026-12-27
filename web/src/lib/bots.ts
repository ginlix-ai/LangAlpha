/**
 * What the app knows about bots without asking the server: how a handle is
 * spelled, which thread is a bot's conversation and who answers there, what
 * a bot's avatar shows, and how a save shows before the server answers.
 */
import type { ThreadBotRole } from '@/types/api';
import type { Bot, BotPatch, BotSettings } from '@/types/bots';

/** The server's rule for a handle: 2 to 24 characters, lowercase letters,
 *  digits and dashes, not starting with a dash. */
export const BOT_HANDLE_PATTERN = /^[a-z0-9][a-z0-9-]{1,23}$/;
export const BOT_HANDLE_MAX = 24;
export const BOT_NAME_MAX = 40;
export const BOT_DESCRIPTION_MAX = 2000;

export function isValidBotHandle(handle: string): boolean {
  return BOT_HANDLE_PATTERN.test(handle);
}

/** A name's handle: `Ada Lovelace` is `ada-lovelace`. Letters lose their
 *  accents and anything else becomes one dash. Too long, it is cut after the
 *  last word that fits (`Quarterly Earnings Analyst` is `quarterly-earnings`),
 *  or at the limit when the first word alone is longer, as the server cuts
 *  it. A name with no Latin letters or digits has none (''). */
export function handleFromName(name: string): string {
  const slug = name
    .normalize('NFKD')
    .replace(/[̀-ͯ]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
  if (slug.length <= BOT_HANDLE_MAX) return slug;
  let head = slug.slice(0, BOT_HANDLE_MAX);
  if (slug[BOT_HANDLE_MAX] !== '-' && head.includes('-')) head = head.slice(0, head.lastIndexOf('-'));
  return head.replace(/-+$/, '');
}

/** A handle as it is typed: lowercase, a space or underscore as a dash, and
 *  nothing the server refuses. Leading and trailing dashes stay while typing,
 *  so `ada-` can become `ada-2`. */
export function typedHandle(raw: string): string {
  return raw
    .toLowerCase()
    .replace(/^@/, '')
    .replace(/[\s_]+/g, '-')
    .replace(/[^a-z0-9-]/g, '')
    .slice(0, BOT_HANDLE_MAX);
}

/** The letter on a bot's round avatar. */
export function botInitial(name: string): string {
  const first = Array.from(name.trim())[0];
  return first ? first.toLocaleUpperCase() : '?';
}

/**
 * The bot whose own conversation a thread is, by its id; undefined for any
 * other thread, work a bot handed off among them. A bot's conversation is its
 * bot's to keep: the server refuses a rename, archive or delete of it, and no
 * list holds it to show a pin, so no row offers those.
 */
export function conversationBotId(
  thread: { bot_id?: string | null; bot_role?: ThreadBotRole | null } | null | undefined,
): string | undefined {
  return thread?.bot_role === 'conversation' && thread.bot_id ? thread.bot_id : undefined;
}

/** The bot whose chat with the viewer `threadId` is, in a bots list. */
export function conversationBotOf(bots: readonly Bot[] | undefined, threadId: string | null | undefined): Bot | undefined {
  return threadId ? bots?.find((bot) => bot.thread_id === threadId) : undefined;
}

/**
 * Whether the reader may share a thread by link, where it may be a bot's
 * conversation (`chat`, null for any other thread): their own bot's, once the
 * bots list says it is theirs. A workspace bot's private chat lives on its
 * workspace's account.
 */
export function mayShareBotChat(chat: { bot: Bot | undefined } | null): boolean {
  return !chat || (!!chat.bot && !chat.bot.shared);
}

/** Who answers in a thread: its bot, else the Chief of Staff in Home and the
 *  analyst in a workspace. */
export function answererName(botName: string | null | undefined, isHome: boolean, t: (key: string) => string): string {
  return botName || (isHome ? t('agents.chiefOfStaff') : t('agents.analyst'));
}

/** The first line of what a bot does, kept short enough to read at a glance. */
export function firstLine(description: string, max = 140): string {
  const line = description.trim().split(/\n/)[0]?.trim() ?? '';
  if (line.length <= max) return line;
  const cut = line.slice(0, max);
  const lastSpace = cut.lastIndexOf(' ');
  return `${(lastSpace > max * 0.6 ? cut.slice(0, lastSpace) : cut).replace(/[\s,.;:]+$/, '')}…`;
}

/**
 * A bot as the server will hold it after a patch, for the list to show at
 * once. Mirrors the server's one implied change: a description the person
 * saves without saying who keeps it is theirs from then on.
 */
export function applyBotPatch(bot: Bot, patch: BotPatch): Bot {
  const settings: BotSettings = { ...bot.settings, ...patch.settings };
  if (patch.description?.trim() && patch.settings?.keeps_description === undefined) {
    settings.keeps_description = false;
  }
  return { ...bot, ...patch, settings };
}

/**
 * `bot` with what `patch` changed on `before` put back, for a refused save:
 * only the fields the patch set, and only where nothing has moved them since,
 * so another save made meanwhile stands.
 */
export function revertBotPatch(bot: Bot, before: Bot, patch: BotPatch): Bot {
  const applied = applyBotPatch(before, patch);
  const fields = (Object.keys(patch) as (keyof BotPatch)[]).filter((key) => key !== 'settings');
  const settings = Object.keys(applied.settings) as (keyof BotSettings)[];
  return {
    ...putBack(bot, before, applied, fields),
    settings: putBack(bot.settings, before.settings, applied.settings, settings),
  };
}

/** `now` with each of `keys` that `set` changed on `was` back as `was` had
 *  it, where `now` still holds what `set` did. */
function putBack<T extends object>(now: T, was: T, set: T, keys: readonly (keyof T)[]): T {
  const next = { ...now };
  for (const key of keys) {
    if (was[key] === set[key] || now[key] !== set[key]) continue;
    if (key in was) next[key] = was[key];
    else delete next[key];
  }
  return next;
}

/** Whether the bot writes its own description, from its conversation. */
export function keepsDescription(bot: Pick<Bot, 'settings'>): boolean {
  return bot.settings?.keeps_description === true;
}
