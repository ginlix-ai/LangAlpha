/**
 * Which computer surface is open, as a tiny external store.
 *
 * The Computers dialog is opened from places that share no parent below the
 * page root: the gallery toolbar, a workspace card's machine line, and the disk
 * warnings in the gallery and in a chat. So the dialog mounts once at the root
 * and every opener writes here instead of threading callbacks down.
 */
import { useEffect, useSyncExternalStore } from 'react';

import { registerAuthReset } from '@/lib/authResets';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import type { ResourceTier, Workspace } from '@/types/api';
import { holdReload } from '@/lib/reloadHolds';
import { createValueStore } from '@/lib/valueStore';

/**
 * What the Computers dialog opens onto: its rail, with `computerId`'s card in
 * the middle; one machine's details; or the New computer form, which is then
 * the destination (its cancel closes the panel too), with This Mac picked on
 * it when `pick` says so.
 *
 * `returnTo` names what the panel was opened from when that is where the
 * reader goes back to: Settings' Computers section, which lists the machines
 * itself, Claude Code's view, or the workspace on this computer. The panel then
 * holds one machine or the form, and leaving either closes it onto that
 * place rather than going to the rail.
 */
export type ComputersPanelView =
  // The list is the rail itself, so it has nothing to return to.
  | { view: 'list'; computerId?: string | null; returnTo?: never }
  // `focus` lands on the connection page, and on the setting it names there if any, rather than the overview.
  // `move` opens the dialog of its move to another computer over them.
  // `reconnect` opens the reconnect dialog over them, for a button that already says so; `command`, past a Windows PC's own fix.
  | { view: 'details'; computerId: string; returnTo?: ComputersReturn; focus?: DetailsFocus; reconnect?: true | 'command'; move?: true }
  | { view: 'create'; pick?: 'thisMac'; returnTo?: ComputersReturn };

/** What a link into a machine's details is about. */
export type DetailsFocus = 'connection' | 'keepAwake';

/** Where the panel closes back to, in place of its rail. */
export type ComputersReturn = 'settings' | 'claudeCode' | { workspaceId: string; name: string };

/** Settings' Computers section, which lists the machines and mounts the panel. */
export const COMPUTERS_SETTINGS_URL = '/settings?tab=computers';

export interface ComputersPanelState {
  /** The Computers dialog, null when closed. */
  panel: ComputersPanelView | null;
  /** Counts the openings, so one made while the dialog shows starts it afresh. */
  opening: number;
  /** The change-spec dialog for one machine, opened on its own. */
  specComputerId: string | null;
  /** What the opener needs of it, where it needs a size. */
  specRequest: SpecRequest | null;
}

/**
 * An opener that needs a size: the dialog opens on `tier`, and where the
 * plan keeps that size closed, says why (`leadKey`) and links the plan page
 * at `planUrl`, which sends the user back.
 */
export interface SpecRequest {
  tier: ResourceTier;
  planUrl: string | null;
  leadKey: string;
  /** The user is back from the plan page, so the server reads the plan again
   *  before it refuses the change. */
  planChanged?: boolean;
}

/** The query that opens the change-spec dialog on a computer at the size
 *  Claude Code runs at, wherever a page mounts the dialog's host: how a link
 *  that cannot run code (a refusal kept in a thread, the plan page's way
 *  back) asks for it. */
export const RESIZE_PARAM = 'resize';

/** Beside `RESIZE_PARAM` on the plan page's way back only: the plan may
 *  have just changed, so the server reads it again rather than answer from
 *  what it read before the trip. */
export const PLAN_CHANGED_PARAM = 'plan_changed';

/** `RESIZE_PARAM`'s value that names Home's computer rather than one by id:
 *  how the plan page, once an upgrade lets Home be larger, offers to resize
 *  it, at the size `TIER_PARAM` names. */
export const RESIZE_HOME = 'home';
export const TIER_PARAM = 'tier';

const INITIAL: ComputersPanelState = { panel: null, opening: 0, specComputerId: null, specRequest: null };
const store = createValueStore<ComputersPanelState>(INITIAL);
// Survives the page unmount, so a sign-out must not reopen it for the next account.
registerAuthReset(() => set(INITIAL));

// An open request outlives the page that made it (Getting Started opens the
// dialog, then goes to chat), so a stale-build reload waits until it closes.
let releaseReload: (() => void) | null = null;

function set(next: Partial<ComputersPanelState>) {
  const state = { ...store.get(), ...next };
  store.set(state);
  if (state.panel || state.specComputerId) releaseReload ??= holdReload();
  else if (releaseReload) {
    releaseReload();
    releaseReload = null;
  }
}

export function openComputersPanel(panel: ComputersPanelView = { view: 'list' }) {
  set({ panel, opening: store.get().opening + 1 });
}

// A workspace can only open its own machine. Never fall back to the first
// computer while the workspace or its permissions are loading.
export function workspaceComputerAction(workspace: Workspace | undefined, allowed: boolean) {
  if (!allowed || !workspace?.computer_id || isHomeWorkspace(workspace)) return null;
  const { computer_id: computerId, workspace_id: workspaceId, name } = workspace;
  return () => openComputersPanel({ view: 'details', computerId, returnTo: { workspaceId, name } });
}

export function closeComputersPanel() {
  set({ panel: null });
}

export function openComputerSpec(computerId: string, request: SpecRequest | null = null) {
  set({ specComputerId: computerId, specRequest: request });
}

export function closeComputerSpec() {
  set({ specComputerId: null, specRequest: null });
}

/** A page that mounts the dialogs' host. `planInPlace`: it holds nothing a
 *  new tab would save, so the plan page opens in its tab and the way back
 *  is one tab. */
interface ComputersHost {
  planInPlace: boolean;
}

// The mounted hosts. A request made where none is mounted (a composer on the
// dashboard) would show nothing, then open unasked on the next page that
// mounts one.
const hosts: ComputersHost[] = [];

/** Registers the calling host while it stays mounted. */
export function useComputersHost(planInPlace: boolean) {
  useEffect(() => {
    const host = { planInPlace };
    hosts.push(host);
    return () => {
      hosts.splice(hosts.indexOf(host), 1);
    };
  }, [planInPlace]);
}

/**
 * Closes the dialogs as the page that hosts them goes, since a back gesture
 * skips their own close: left open, they would come back on the next page with
 * a host, and hold the stale-build reload until then. A panel opened for
 * Settings is left by every other page, as its opener navigates there from
 * that page (Getting started) and Settings shows it.
 */
export function useCloseComputersOnLeave(page: 'settings' | 'other' = 'other') {
  useEffect(() => () => {
    if (page === 'settings' || store.get().panel?.returnTo !== 'settings') closeComputersPanel();
    closeComputerSpec();
  }, [page]);
}

/** Whether a page that shows the computer dialogs is mounted. */
export function computersHostMounted(): boolean {
  return hosts.length > 0;
}

/** Whether the page on screen opens the plan page in its own tab. */
export function plansOpenInPlace(): boolean {
  return hosts.some((host) => host.planInPlace);
}

export function useComputersPanel(): ComputersPanelState {
  return useSyncExternalStore(store.subscribe, store.get);
}
