/**
 * Whose bot is whose in a shared chat. Names and handles may repeat across
 * owners (one person's handles are unique), and nobody is made to rename: a
 * bot is always shown with its owner, and `@ada` calls the writer's own Ada
 * before a teammate's they may call.
 * What tells two bots apart is read here, once, from what the chat already
 * holds: the bots that can be called in it now (`GET /shared-workspaces/{id}/bots`
 * for the chat) and the bots its posts name.
 */
import { createContext } from 'react';
import { isWorkspaceBotKind, type Bot, type BotOwnerKind, type SeatedBot, type StoredBotLook, type ThreadPost } from '@/types/bots';

export interface BotOwner {
  /** For a workspace's bot, the account that holds the workspace, which is
   *  nobody in the chat. */
  userId: string;
  /** For a workspace's bot, the workspace's name. */
  name: string | null;
  /** Absent where the server does not say, which is a person's. */
  kind?: BotOwnerKind;
}

/** A bot as a post or the chat's list names it. */
export interface BotRef {
  /** Null once the bot is deleted. */
  botId: string | null;
  name: string;
  handle: string;
  owner: BotOwner;
  /** Its look as its owner set it, as the server sends it for every viewer;
   *  none draws one from the name. */
  avatar?: StoredBotLook;
}

/** Where a bot is, seen from this chat: in it alone, in the whole workspace,
 *  no longer here, deleted, or not known yet (the chat's list is loading). */
export type BotWhere = 'chat' | 'workspace' | 'gone' | 'deleted' | null;

export interface ChatBotDirectory {
  /** Every bot seen in this chat, by id: one in it now as it is now, any
   *  other as its latest post named it. */
  known: ReadonlyMap<string, BotRef>;
  /** The bots that can be called in it now. */
  seated: ReadonlyMap<string, SeatedBot>;
  /** The chat's list has been read, so a bot missing from it is not here. */
  seatedRead: boolean;
  /** The viewer's own bots, once read; null while unknown. */
  mine: ReadonlyMap<string, Bot> | null;
  meId: string | null;
}

export const ChatBotsContext = createContext<ChatBotDirectory | undefined>(undefined);

/** The bot that wrote a bot's post, as it was named then. */
export function authorRef(post: ThreadPost): BotRef | null {
  const { author } = post;
  if (author.kind !== 'bot') return null;
  return {
    botId: author.bot_id ?? null,
    name: author.bot_name || author.name || author.bot_handle || '',
    handle: author.bot_handle ?? '',
    owner: {
      userId: author.user_id,
      name: author.owner_name ?? author.home_workspace?.name ?? null,
      ...(author.owner_kind ? { kind: author.owner_kind } : {}),
    },
    avatar: author.bot_avatar,
  };
}

/** A workspace's bot, which the chat names by its workspace. */
export const isWorkspaceBot = (ref: BotRef): boolean => isWorkspaceBotKind(ref.owner.kind);

/** The bots a member's post calls, in its order. Each one's owner is the
 *  post's writer where an older server leaves it out, since a member then
 *  called only their own bots. */
export function calledRefs(post: ThreadPost): BotRef[] {
  return post.to_bots.map((bot) => {
    const owner: BotOwner = bot.owner
      ? {
        userId: bot.owner.user_id,
        name: bot.owner.name ?? bot.owner.home_workspace?.name ?? null,
        ...(bot.owner.kind ? { kind: bot.owner.kind } : {}),
      }
      : { userId: post.author.user_id, name: post.author.name };
    return { botId: bot.bot_id, name: bot.name, handle: bot.handle, owner, avatar: bot.avatar };
  });
}

/** The bots a post names: the one that wrote it, or the ones it calls. */
const refsOf = (post: ThreadPost): BotRef[] => {
  const author = authorRef(post);
  return author ? [author] : calledRefs(post);
};

const seatedRef = (bot: SeatedBot): BotRef => ({
  botId: bot.bot_id,
  name: bot.name,
  handle: bot.handle,
  owner: {
    userId: bot.owner.user_id,
    // A workspace's name, where the server gives it apart only.
    name: bot.owner.name ?? bot.home_workspace?.name ?? null,
    ...(bot.kind ? { kind: bot.kind } : {}),
  },
  avatar: bot.avatar,
});

export function chatBotDirectory({ seated, seatedRead, posts, mine, meId }: {
  seated: readonly SeatedBot[];
  seatedRead: boolean;
  posts: readonly ThreadPost[];
  mine: readonly Bot[] | null | undefined;
  meId: string | null;
}): ChatBotDirectory {
  const known = new Map<string, BotRef>();
  for (const post of posts) {
    for (const ref of refsOf(post)) if (ref.botId) known.set(ref.botId, ref);
  }
  const seatedById = new Map<string, SeatedBot>();
  for (const bot of seated) {
    seatedById.set(bot.bot_id, bot);
    known.set(bot.bot_id, seatedRef(bot));
  }
  return {
    known,
    seated: seatedById,
    seatedRead,
    mine: mine ? new Map(mine.map((b) => [b.bot_id, b])) : null,
    meId,
  };
}

/** `dir` with the bots `posts` name added, for a list the directory was not
 *  read from: a bot since taken out may have written only there. */
export function withBotsOf(dir: ChatBotDirectory | undefined, posts: readonly ThreadPost[]): ChatBotDirectory | undefined {
  if (!dir) return dir;
  const known = new Map<string, BotRef>();
  for (const post of posts) {
    for (const ref of refsOf(post)) if (ref.botId && !dir.known.has(ref.botId)) known.set(ref.botId, ref);
  }
  return known.size ? { ...dir, known: new Map([...dir.known, ...known]) } : dir;
}

/** The bot as it is now where that is known (renamed since a post named
 *  it), else as `ref` names it. */
export function currentRef(dir: ChatBotDirectory | undefined, ref: BotRef): BotRef {
  if (!dir || !ref.botId) return ref;
  const seated = dir.seated.get(ref.botId);
  if (seated) return seatedRef(seated);
  const own = ref.owner.userId === dir.meId ? dir.mine?.get(ref.botId) : undefined;
  return own ? { ...ref, name: own.name, handle: own.handle, avatar: own.settings?.avatar } : ref;
}

/** The name a bot's generated character is seeded from: its current one, so
 *  every place that draws it draws the same one after a rename. */
export const avatarNameOf = (dir: ChatBotDirectory | undefined, ref: BotRef): string =>
  currentRef(dir, ref).name || ref.name;

export function botWhere(dir: ChatBotDirectory | undefined, ref: BotRef): BotWhere {
  if (!ref.botId) return 'deleted';
  if (!dir) return null;
  const seated = dir.seated.get(ref.botId);
  if (seated) return seated.place === 'workspace' ? 'workspace' : 'chat';
  if (ref.owner.userId === dir.meId && dir.mine) return dir.mine.has(ref.botId) ? 'gone' : 'deleted';
  return dir.seatedRead ? 'gone' : null;
}

const same = (a: string, b: string) => !!a && a.toLocaleLowerCase() === b.toLocaleLowerCase();

/** Another person's bot in this chat shares this one's name or handle, so
 *  the bot is named with its owner even where one would not otherwise be. */
export function ownerClash(dir: ChatBotDirectory | undefined, ref: BotRef): boolean {
  if (!dir) return false;
  const me = currentRef(dir, ref);
  for (const other of dir.known.values()) {
    if (other.botId === ref.botId || other.owner.userId === ref.owner.userId) continue;
    if (same(other.name, me.name) || same(other.handle, me.handle)) return true;
  }
  return false;
}

/** The same person has another bot of this name in this chat, so the name
 *  needs its handle beside it. */
export function ownNameTwin(dir: ChatBotDirectory | undefined, ref: BotRef, name = ref.name): boolean {
  if (!dir) return false;
  for (const other of dir.known.values()) {
    if (other.botId !== ref.botId && other.owner.userId === ref.owner.userId && same(other.name, name)) return true;
  }
  return false;
}

/** How a short owner tag names a person: their first name, or the whole name
 *  where another owner in `among` has the same first one. */
export function shortOwnerName(name: string | null, among: readonly (string | null)[] = []): string | null {
  const whole = name?.trim();
  if (!whole) return null;
  const first = whole.split(/\s+/)[0];
  const firstOf = (other: string | null) => other?.trim().split(/\s+/)[0] ?? '';
  return among.some((other) => other?.trim() !== whole && same(firstOf(other), first)) ? whole : first;
}

/** The owners of the other people's bots `ref` clashes with, for
 *  {@link shortOwnerName}. */
export function clashingOwners(dir: ChatBotDirectory | undefined, ref: BotRef): (string | null)[] {
  if (!dir) return [];
  const me = currentRef(dir, ref);
  return [...dir.known.values()]
    .filter((o) => o.botId !== ref.botId && o.owner.userId !== ref.owner.userId && (same(o.name, me.name) || same(o.handle, me.handle)))
    .map((o) => o.owner.name);
}
