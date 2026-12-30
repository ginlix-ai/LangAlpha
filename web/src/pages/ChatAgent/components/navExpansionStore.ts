import { useSyncExternalStore } from 'react';
import * as z from 'zod/mini';
import { useNavPrefs } from '../utils/navPrefs';

// Workspace folders stay expanded across cached panels and route changes.
//
// It lives in its own module (not in NavigationPanel.tsx) for two reasons:
//   1. NavigationPanel.tsx can then export only its component, so Vite Fast
//      Refresh hot-swaps it cleanly during dev instead of forcing a full reload.
//   2. The state is anchored on `globalThis`, so even if this module is itself
//      re-evaluated by HMR the panels keep reading the same set. A second set
//      instance would desync cached panels: a folder opened in one panel would
//      render collapsed in another.
//
// State resets only on a real page reload (globalThis is fresh then). That
// matches the product rule: a manually expanded folder stays open all session.
//
// The one exception is what a person chose for a bot: its threads folded, or
// shown. Forgotten at reload, that choice would be undone each time, where a
// folder forgotten at reload only goes back to its compact default. So it is
// also kept on this device, as the panel's display options are.

interface NavExpansionState {
  workspaces: Set<string>;
  /** Whether a bot's threads are folded, for each bot the person folded or
   *  opened; the others start as the display options say. */
  botFolds?: Map<string, boolean>;
  /** A thread asked to be shown in its workspace, until the visible panel has. */
  reveal?: RevealRequest | null;
  /** Whether the Bots section lists every bot, past the first few. */
  allBots?: boolean;
  version: number;
  listeners: Set<() => void>;
}

const BOT_FOLDS_KEY = 'nav.botFolds';
/** The folded bots alone, as kept before a bot could be kept open. */
const FOLDED_BOTS_KEY = 'nav.foldedBots';

// An entry that is no fold reads as null and is left out, so it costs no other.
const botFoldsSchema = z.record(z.string(), z.catch(z.nullable(z.boolean()), null));
const foldedBotsSchema = z.array(z.catch(z.nullable(z.string()), null));

function loadBotFolds(): Map<string, boolean> {
  const folds = new Map<string, boolean>();
  try {
    const kept = localStorage.getItem(BOT_FOLDS_KEY);
    if (kept !== null) {
      const read = botFoldsSchema.safeParse(JSON.parse(kept));
      for (const [id, folded] of Object.entries(read.data ?? {})) if (folded !== null) folds.set(id, folded);
    } else {
      const read = foldedBotsSchema.safeParse(JSON.parse(localStorage.getItem(FOLDED_BOTS_KEY) ?? '[]'));
      for (const id of read.data ?? []) if (id !== null) folds.set(id, true);
    }
  } catch {
    // Unreadable or not JSON: every bot starts as the display options say.
  }
  return folds;
}

const KEY = '__langalpha_nav_expansion__';
const root = globalThis as unknown as Record<string, unknown>;

const state: NavExpansionState =
  (root[KEY] as NavExpansionState | undefined) ??
  ((root[KEY] = { workspaces: new Set<string>(), version: 0, listeners: new Set<() => void>() }) as NavExpansionState);

// Live set — read directly in render; mutate then call notifyNavExpansion().
export const expandedWorkspaces = state.workspaces;
// A state an older copy of this module made has none.
const botFolds = (state.botFolds ??= loadBotFolds());

function saveBotFolds(): void {
  try {
    if (botFolds.size) localStorage.setItem(BOT_FOLDS_KEY, JSON.stringify(Object.fromEntries(botFolds)));
    else localStorage.removeItem(BOT_FOLDS_KEY);
    localStorage.removeItem(FOLDED_BOTS_KEY);
  } catch {
    // Storage unavailable (private mode): the fold still holds for the session.
  }
}

// Live external store: bump a version and ping every subscribed panel so cached
// ChatViews re-render on any toggle and never show stale folder state.
export function notifyNavExpansion(): void {
  state.version += 1;
  state.listeners.forEach((fn) => fn());
}

export function subscribeNavExpansion(fn: () => void): () => void {
  state.listeners.add(fn);
  return () => {
    state.listeners.delete(fn);
  };
}

export function getNavExpansionVersion(): number {
  return state.version;
}

// Toggle a workspace folder open/closed.
export function toggleWorkspaceExpansion(workspaceId: string): void {
  if (state.workspaces.has(workspaceId)) {
    state.workspaces.delete(workspaceId);
  } else {
    state.workspaces.add(workspaceId);
  }
  notifyNavExpansion();
}

/** Whether a bot's threads are folded, as a snapshot that changes with it. */
export function useBotFolded(botId: string): boolean {
  const { botThreadsOpen } = useNavPrefs();
  return useSyncExternalStore(subscribeNavExpansion, () => botFolds.get(botId) ?? !botThreadsOpen);
}

/** Folds a bot's threads away or shows them, whatever bots start as from then on. */
export function setBotFolded(botId: string, folded: boolean): void {
  botFolds.set(botId, folded);
  saveBotFolds();
  notifyNavExpansion();
}

/** Whether the Bots section lists every bot, as a snapshot that changes with it.
 *  An expansion like a folder's: it holds for the session, not across reloads. */
export function useAllBotsShown(): boolean {
  return useSyncExternalStore(subscribeNavExpansion, () => !!state.allBots);
}

export function setAllBotsShown(shown: boolean): void {
  if (!!state.allBots === shown) return;
  state.allBots = shown;
  notifyNavExpansion();
}

/**
 * Forgets the folds of bots no longer listed. Unlike the workspace list, the bot
 * list is whole, so a bot missing from it is gone.
 */
export function keepBotFolds(listed: Iterable<string>): void {
  const keep = new Set(listed);
  let dropped = false;
  for (const id of botFolds.keys()) {
    if (!keep.has(id)) dropped = botFolds.delete(id) || dropped;
  }
  if (!dropped) return;
  saveBotFolds();
  notifyNavExpansion();
}

// Reset on logout/teardown. Bumps the version via notifyNavExpansion() like
// every other mutator, so the store API stays uniform and no future caller has
// to know this path is special. On logout the panel is already unmounted, so
// the notify is a harmless no-op there (zero subscribers) — the consistency is
// the point. forgetNavPanelExpansion (below) stays quiet by design: it runs
// only on workspace delete, where the workspace-list invalidation already
// repaints the affected row.
export function resetNavPanelExpansion(): void {
  state.workspaces.clear();
  state.reveal = null;
  state.allBots = false;
  // The folds name the account's bots, which the next account on this
  // device does not have.
  botFolds.clear();
  saveBotFolds();
  notifyNavExpansion();
}

// Forget a deleted workspace so the mount-effect doesn't re-expand it (and fire
// a spurious threads 404) on the next panel remount. Only deletion is a safe
// prune signal — the workspace list is a paged/limited slice, so absence there
// can mean "scrolled out", not "gone".
export function forgetNavPanelExpansion(workspaceId: string): void {
  state.workspaces.delete(workspaceId);
}


/** "Show in workspace": a thread to bring into view under its workspace. */
export interface RevealRequest {
  wsId: string;
  threadId: string;
  /** Tells one request from the next, for the same thread or after one is done. */
  seq: number;
  /** Its section has been unfolded for it (`startReveal`). */
  started?: boolean;
}

// Counts every request, never reset with one: the panel tells a new request
// from the one it last served by this alone.
let revealSeq = 0;

/** Opens the thread's workspace and asks the visible panel to bring it into view. */
export function revealInWorkspace(wsId: string, threadId: string): void {
  state.workspaces.add(wsId);
  revealSeq += 1;
  state.reveal = { wsId, threadId, seq: revealSeq };
  notifyNavExpansion();
}

/** The reveal waiting to be done, as a snapshot that changes with it. */
export function useRevealRequest(): RevealRequest | null {
  return useSyncExternalStore(subscribeNavExpansion, () => state.reveal ?? null);
}

/**
 * Whether this is a reveal's first start, which unfolds its section. Kept with
 * the request, not the panel: a fold made since holds when another panel, or
 * the phone's drawer opened again, takes the request up.
 */
export function startReveal(seq: number): boolean {
  if (state.reveal?.seq !== seq || state.reveal.started) return false;
  state.reveal.started = true;
  return true;
}

/** Marks a reveal done, unless a newer one has replaced it. */
export function finishReveal(seq: number): void {
  if (state.reveal?.seq !== seq) return;
  state.reveal = null;
  notifyNavExpansion();
}
