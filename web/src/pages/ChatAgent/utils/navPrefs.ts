import { useSyncExternalStore } from 'react';
import * as z from 'zod/mini';
import { readSavedJson } from '@/lib/savedJson';

/**
 * Navigation panel display preferences, persisted to localStorage.
 * Module-level store (like the panel's pin state) so every panel instance —
 * one mounts per cached ChatView — sees the same values.
 */
/** Workspace ordering — mirrors the workspace gallery's sort modes. */
export type NavOrderBy = 'activity' | 'name' | 'custom';

/** Where the threads a person's bots handed work to are listed: under the
 *  bot, in their workspace, or in both. */
export type BotThreadsPlace = 'bot' | 'workspace' | 'both';

/** What the threads under a bot are ordered by, the latest first. */
export type BotThreadsOrder = 'activity' | 'created';

const NAV_SECTIONS = ['bots', 'workspaces', 'shared'] as const;
/** A section of the panel's list, each folded on its own. */
export type NavSectionName = (typeof NAV_SECTIONS)[number];

export interface NavDisplayPrefs {
  /** Workspaces visible before the "Load all" row; 'all' shows everything. */
  workspaceLimit: number | 'all';
  /** Threads fetched/shown per workspace page ("Show more" loads another page). */
  threadPageSize: number;
  /** Workspace order: recency ('activity'), alphabetical ('name'), or the
   *  manual/pinned arrangement ('custom', synced with the gallery). */
  orderBy: NavOrderBy;
  /** Where a bot's handed-off threads are listed. With 'workspace' a bot is
   *  one row; with 'bot' its workspace's list leaves them out. */
  botThreadsIn: BotThreadsPlace;
  botThreadsOrder: BotThreadsOrder;
  /** Whether a bot's threads start open. One the person folded or opened by
   *  hand keeps to that (`navExpansionStore`). */
  botThreadsOpen: boolean;
  /** Sections folded to their header. */
  foldedSections: readonly NavSectionName[];
}

const STORAGE_KEY = 'nav.display';

export const NAV_PREFS_DEFAULTS: NavDisplayPrefs = {
  // 'all' by default so the nav reads as a browsable workspace tree. Only names
  // are paged (100 at a time beyond the first 20) and threads stay lazy per
  // expand, so the first-load cost is metadata-only — intentional, not a cap bug.
  workspaceLimit: 'all',
  threadPageSize: 10,
  orderBy: 'custom',
  botThreadsIn: 'bot',
  botThreadsOrder: 'activity',
  botThreadsOpen: true,
  foldedSections: [],
};

const count = z.int().check(z.positive());
// Read field by field: a value that is none of its choices costs only itself.
const savedSchema = z.pipe(
  z.object({
    workspaceLimit: z.catch(z.union([z.literal('all'), count]), NAV_PREFS_DEFAULTS.workspaceLimit),
    threadPageSize: z.catch(count, NAV_PREFS_DEFAULTS.threadPageSize),
    orderBy: z.catch(z.enum(['activity', 'name', 'custom']), NAV_PREFS_DEFAULTS.orderBy),
    botThreadsIn: z.catch(z.optional(z.enum(['bot', 'workspace', 'both'])), undefined),
    // The switch `botThreadsIn` replaced: off listed them in their workspace only.
    groupBotThreads: z.catch(z.optional(z.boolean()), undefined),
    botThreadsOrder: z.catch(z.enum(['activity', 'created']), NAV_PREFS_DEFAULTS.botThreadsOrder),
    botThreadsOpen: z.catch(z.boolean(), NAV_PREFS_DEFAULTS.botThreadsOpen),
    foldedSections: z.catch(z.array(z.string()), []),
  }),
  z.transform(({ groupBotThreads, ...saved }): NavDisplayPrefs => ({
    ...saved,
    botThreadsIn: saved.botThreadsIn ?? (groupBotThreads === false ? 'workspace' : NAV_PREFS_DEFAULTS.botThreadsIn),
    foldedSections: NAV_SECTIONS.filter((section) => saved.foldedSections.includes(section)),
  })),
);

let _prefs: NavDisplayPrefs =
  readSavedJson(() => localStorage.getItem(STORAGE_KEY), savedSchema) ?? { ...NAV_PREFS_DEFAULTS };
const _listeners = new Set<() => void>();

export function getNavPrefs(): NavDisplayPrefs {
  return _prefs;
}

export function setNavPrefs(update: Partial<NavDisplayPrefs>): void {
  _prefs = { ..._prefs, ...update };
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(_prefs));
  } catch {
    // Storage unavailable (private mode) — prefs still apply for the session.
  }
  _listeners.forEach((fn) => fn());
}

export function resetNavPrefs(): void {
  _prefs = { ...NAV_PREFS_DEFAULTS };
  try {
    localStorage.removeItem(STORAGE_KEY);
  } catch {
    // ignore
  }
  _listeners.forEach((fn) => fn());
}

function subscribe(fn: () => void): () => void {
  _listeners.add(fn);
  return () => _listeners.delete(fn);
}

export function useNavPrefs(): NavDisplayPrefs {
  return useSyncExternalStore(subscribe, getNavPrefs);
}

export function useSectionFolded(section: NavSectionName): boolean {
  return useSyncExternalStore(subscribe, () => _prefs.foldedSections.includes(section));
}

export function setSectionFolded(section: NavSectionName, folded: boolean): void {
  if (_prefs.foldedSections.includes(section) === folded) return;
  const others = _prefs.foldedSections.filter((name) => name !== section);
  setNavPrefs({ foldedSections: folded ? [...others, section] : others });
}
