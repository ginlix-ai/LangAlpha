import type { ComponentType } from 'react';
import type { QueryClient } from '@tanstack/react-query';
import type { NavItem } from '@/components/nav/navItems';
import type { DesktopMenuCommand } from '@/lib/desktop';
import type { Anchor } from '../types';

/**
 * A page's chunk. Written as `withCopy(() => import('...'), [...])` in the
 * pack's own file, since the build checks that list against the chunk it
 * loads only where the literal is.
 */
export type RouteLoad = () => Promise<{ default: ComponentType }>;

export interface PackRoute {
  /** The first segment of every path, unique across base and packs. */
  section: string;
  paths: readonly string[];
  load: RouteLoad;
  /** False for a page with no motion below it, which then skips the framer download. */
  motion?: false;
  /** Drawn only where this feature flag is on; elsewhere the address goes where unknown ones go. */
  feature?: string;
  /** Warmed once the shell is idle, at this place among the sections; not warmed without one. */
  warm?: Anchor;
}

export interface PackNavItem extends Omit<NavItem, 'requires' | 'gate'> {
  /** Next to a nav item's key (its route path). */
  place: Anchor;
  /** Drawn only on a settled `true` for this name from the pack's `useGates`. */
  gate?: string;
}

/** An item a pack adds to the account menu, above Settings: an in-app place. */
export interface PackAccountMenuItem {
  /** Unique within the pack. */
  id: string;
  /** An in-app path, such as a Settings section's `/settings?tab=<id>`. */
  to: string;
  icon: NavItem['icon'];
  /** A main-catalog key (`+translation`): the menu draws before any lazy namespace loads. */
  labelKey: string;
}

export interface PackMenuCommand {
  route: string;
  /** Declared to the shell only on a settled `true` for this name from the pack's `useGates`. */
  gate?: string;
}

/** A pack's answers to its gates, each `undefined` while it is still being worked out. */
export type PackGates = Readonly<Record<string, boolean | undefined>>;

/** What a pack's feed handler has to hand. */
export interface FeedEventContext {
  queryClient: QueryClient;
}

/**
 * A pack's answer to one of its own events on the user feed: the whole
 * `thread_lifecycle` frame, `type` and `v` included. An event to act on once,
 * not state: the feed has no replay, so what it refreshes must also be read
 * on the next load. It may be async; a rejection is reported as a throw is.
 */
export type FeedEventHandler = (
  event: Readonly<Record<string, unknown>>,
  context: FeedEventContext,
) => void | Promise<unknown>;

/** What a pack adds to the app shell, from `src/packs/<name>/slots/shell.tsx`. */
export interface ShellPart {
  routes?: readonly PackRoute[];
  nav?: readonly PackNavItem[];
  accountMenu?: readonly PackAccountMenuItem[];
  menuCommands?: Partial<Record<DesktopMenuCommand, PackMenuCommand>>;
  /** The page the app opens on; at most one selected pack may name one, unless the product names the page (`VITE_OPENING`). */
  opening?: string;
  /**
   * Called on every render of what draws gated entries, so it follows the
   * rules of hooks, and whether or not the server runs the pack: a query it
   * makes takes `enabled` from `useSettledServerPacks()`, or it asks a server
   * that has none of the pack's routes.
   */
  useGates?: () => PackGates;
  /** Drops what this tab keeps for a workspace that is now deleted (a page's remembered threads in it). */
  forgetWorkspace?: (workspaceId: string) => void;
  /**
   * Keys of the preferences row's `other_preference` that a reset saves back
   * after it clears the row, as it does the look, because nothing else
   * records them (a list of pages the server keeps a copy of).
   */
  keptOnPreferenceReset?: readonly string[];
  /**
   * The words of the wall behind the page loader, in the order they repeat
   * along each row: set dressing in the pack's own vocabulary. With none from
   * any pack the loader draws its label alone.
   */
  loadingWall?: readonly string[];
  /**
   * The pack's own user feed events, by their full type, `<pack>.<name>`.
   * They run in the feed client, which loads with the shell, so a handler
   * imports what it refreshes (a query key) and never a page.
   */
  feedEvents?: Readonly<Record<string, FeedEventHandler>>;
}

/** Every pack's gates, keyed by pack. */
export type AllPackGates = Readonly<Record<string, PackGates | undefined>>;
