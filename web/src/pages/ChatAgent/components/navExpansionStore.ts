import { useSyncExternalStore } from 'react';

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
// The one exception is the bots a person folded. A bot's threads start open,
// so a fold forgotten at reload would undo the person's choice each time,
// where a folder forgotten at reload only goes back to its compact default.
// That set is also kept on this device, as the panel's display options are.

interface NavExpansionState {
  workspaces: Set<string>;
  /** Bots whose handed-off threads are folded away; every other bot shows them. */
  foldedBots?: Set<string>;
  /** A thread asked to be shown in its workspace, until the visible panel has. */
  reveal?: RevealRequest | null;
  /** Whether the Bots section lists every bot, past the first few. */
  allBots?: boolean;
  version: number;
  listeners: Set<() => void>;
}

const FOLDED_BOTS_KEY = 'nav.foldedBots';

function loadFoldedBots(): Set<string> {
  try {
    const raw: unknown = JSON.parse(localStorage.getItem(FOLDED_BOTS_KEY) ?? '[]');
    return new Set(Array.isArray(raw) ? raw.filter((id): id is string => typeof id === 'string') : []);
  } catch {
    return new Set();
  }
}

const KEY = '__langalpha_nav_expansion__';
const root = globalThis as unknown as Record<string, unknown>;

const state: NavExpansionState =
  (root[KEY] as NavExpansionState | undefined) ??
  ((root[KEY] = { workspaces: new Set<string>(), version: 0, listeners: new Set<() => void>() }) as NavExpansionState);

// Live set — read directly in render; mutate then call notifyNavExpansion().
export const expandedWorkspaces = state.workspaces;
// A state an older copy of this module made has none.
const foldedBots = (state.foldedBots ??= loadFoldedBots());

function saveFoldedBots(): void {
  try {
    if (foldedBots.size) localStorage.setItem(FOLDED_BOTS_KEY, JSON.stringify([...foldedBots]));
    else localStorage.removeItem(FOLDED_BOTS_KEY);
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
  return useSyncExternalStore(subscribeNavExpansion, () => foldedBots.has(botId));
}

/** Folds a bot's threads away, or shows them again. */
export function toggleBotFold(botId: string): void {
  if (!foldedBots.delete(botId)) foldedBots.add(botId);
  saveFoldedBots();
  notifyNavExpansion();
}

/** Shows a bot's threads, as opening one of them does. */
export function unfoldBot(botId: string): void {
  if (!foldedBots.delete(botId)) return;
  saveFoldedBots();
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
 * Forgets folds of bots no longer listed. Unlike the workspace list, the bot
 * list is whole, so a bot missing from it is gone.
 */
export function keepFoldedBots(listed: Iterable<string>): void {
  const keep = new Set(listed);
  let dropped = false;
  for (const id of foldedBots) {
    if (!keep.has(id)) dropped = foldedBots.delete(id) || dropped;
  }
  if (!dropped) return;
  saveFoldedBots();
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
  foldedBots.clear();
  saveFoldedBots();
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
