/**
 * What the composer's `@` menu lists: the person's threads and bots. The
 * threads of the place the composer is in come first (a bot's chat, the
 * threads it handed work to; a workspace, its own), then the newest from
 * everywhere, then the bots, which lead once what is typed starts one's name.
 * Newest activity first throughout. With the `file_mentions` feature on, the
 * workspace's files come first, and a thread or a bot only once its handle is
 * typed. A whole handle leads whatever else matches.
 */
import { matchesAllWords, queryWords } from '@/lib/textMatch';
import type { StoredBotLook } from '@/types/bots';

export interface MentionThread {
  threadId: string;
  handle: string | null;
  /** What names it to the agent (`ThreadMention.ref`). */
  ref: string;
  title: string;
  workspaceId: string;
  updatedAt: string;
  /** What is typed is a handle it had before a rename. */
  formerly?: boolean;
}

/** One of the person's bots an agent can message. */
export interface MentionableBot {
  botId: string;
  name: string;
  handle: string;
  avatar?: StoredBotLook;
  /** When its chat last had words; '' before any. */
  lastAt: string;
}

/** `named`: what is typed is its whole handle. */
export type MentionRow =
  | { key: string; kind: 'thread'; named: boolean; thread: MentionThread }
  | { key: string; kind: 'bot'; named: boolean; bot: MentionableBot }
  | { key: string; kind: 'file'; named: false; path: string };

export interface MentionGroup {
  id: 'files' | 'here' | 'recent' | 'bots';
  rows: MentionRow[];
}

/** Rows a group shows before anything is typed, and once it is. */
const SHOWN = { here: 4, recent: 3, bots: 3 };
const FOUND = { here: 5, recent: 5, bots: 4 };
/** Where the composer is in no place of its own, the newest threads have its room too. */
const RECENT_ALONE = 6;
/** Files listed, and how many beside threads or bots, whose rows stay in view. */
const MOST_FILES = 10;
const FILES_BESIDE = 5;
/** The workspace's own top level, then where deliverables and data go, then the rest. */
const FOLDER_ORDER = ['', 'results', 'data'];

function folderRank(path: string): number {
  const rank = FOLDER_ORDER.indexOf(path.includes('/') ? path.slice(0, path.indexOf('/')) : '');
  return rank < 0 ? FOLDER_ORDER.length : rank;
}

/** Those with the whole handle typed first, the rest as they were. */
const namedFirst = <T>(items: readonly T[], named: (item: T) => boolean): T[] => [...items.filter(named), ...items.filter((item) => !named(item))];

export function mentionGroups({ query, here, elsewhere, bots, files }: {
  /** What is typed after the `@`. */
  query: string;
  /** The threads of the place the composer is in; null where it is in none. */
  here: readonly MentionThread[] | null;
  elsewhere: readonly MentionThread[];
  bots: readonly MentionableBot[];
  /** Listed ahead of threads and bots, which are then found by handle alone: a
   *  whole one while the files load (null). Undefined where `@` lists no files. */
  files?: readonly string[] | null;
}): MentionGroup[] {
  const typed = query.toLowerCase();
  // A word of the draft ends at a space, so several are typed as a handle spells them.
  const words = queryWords(spoken(query));
  const cap = words.length > 0 ? FOUND : SHOWN;
  const finds = (handle: string, name: string) => {
    if (files === undefined) return matchesAllWords(`${name} ${spoken(handle)}`, words);
    return typed !== '' && (files ? handle.startsWith(typed) : handle === typed);
  };

  const rowsOf = (threads: readonly MentionThread[], most: number): MentionRow[] => {
    const byId = new Map(threads.map((thread) => [thread.threadId, thread]));
    const rows = [...byId.values()]
      .filter((thread) => thread.formerly || finds(thread.handle ?? '', thread.title))
      .sort((a, b) => b.updatedAt.localeCompare(a.updatedAt))
      .map((thread): MentionRow => ({ key: `thread:${thread.threadId}`, kind: 'thread', named: !!thread.formerly || thread.handle === typed, thread }));
    return namedFirst(rows, (row) => row.named).slice(0, most);
  };
  const hereIds = new Set(here?.map((thread) => thread.threadId));
  const threadGroups: MentionGroup[] = [
    { id: 'here', rows: rowsOf(here ?? [], cap.here) },
    { id: 'recent', rows: rowsOf(elsewhere.filter((thread) => !hereIds.has(thread.threadId)), here ? cap.recent : Math.max(cap.recent, RECENT_ALONE)) },
  ];

  const starts = (bot: MentionableBot) => typed !== '' && (bot.handle.startsWith(typed) || bot.name.toLowerCase().startsWith(typed));
  const found = bots
    .filter((bot) => finds(bot.handle, bot.name))
    .sort((a, b) => Number(starts(b)) - Number(starts(a)) || b.lastAt.localeCompare(a.lastAt) || a.name.localeCompare(b.name));
  const botRows = found.map((bot): MentionRow => ({ key: `bot:${bot.botId}`, kind: 'bot', named: bot.handle === typed, bot }));
  const botGroup: MentionGroup = { id: 'bots', rows: namedFirst(botRows, (row) => row.named).slice(0, cap.bots) };

  const groups = (found.some(starts) ? [botGroup, ...threadGroups] : [...threadGroups, botGroup]).filter((group) => group.rows.length > 0);
  const paths = (files ?? [])
    .filter((path) => path.toLowerCase().includes(typed))
    .sort((a, b) => folderRank(a) - folderRank(b) || a.localeCompare(b))
    .slice(0, groups.length > 0 ? FILES_BESIDE : MOST_FILES);
  if (paths.length > 0) groups.unshift({ id: 'files', rows: paths.map((path) => ({ key: `file:${path}`, kind: 'file', named: false, path })) });
  return namedFirst(groups, (group) => group.rows.some((row) => row.named));
}

/** A handle, or what is typed of one, as words. */
export const spoken = (handle: string): string => handle.replace(/-/g, ' ');
