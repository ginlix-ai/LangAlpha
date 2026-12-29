import type { WorkspaceSelection } from '@/pages/ChatAgent/utils/api';
import type { ScopeWorkspace } from './reach';

/**
 * The workspaces a connector or a skill is on in, as its page edits them:
 * what is saved, what the reader has changed over it, and the one write
 * between the two.
 */

export interface Reach {
  /** `all` is every workspace, later ones included; `some` is `picked`. */
  mode: 'all' | 'some';
  picked: ReadonlySet<string>;
  /** Workspaces created later start with it on. */
  newWorkspaces: boolean;
}

/** What the reader changed, and nothing else: a workspace they never touched
 *  follows what is saved, so an edit made elsewhere meanwhile is shown and is
 *  not undone by this save. */
export interface ReachDraft {
  mode: Reach['mode'];
  picks: ReadonlyMap<string, boolean>;
  /** Null until it is touched. */
  newWorkspaces: boolean | null;
}

/** Reads the saved deny-list. */
export function savedReach(
  listed: readonly ScopeWorkspace[],
  disabledWorkspaceIds: readonly string[],
  newWorkspaces: boolean,
): Reach {
  const off = new Set(disabledWorkspaceIds);
  const picked = new Set(listed.filter((w) => !off.has(w.id)).map((w) => w.id));
  return {
    mode: newWorkspaces && picked.size === listed.length ? 'all' : 'some',
    picked,
    newWorkspaces,
  };
}

/** The draft with these picks made. One that says what is saved is dropped, or
 *  it would undo an edit made elsewhere before this save. */
export function withPicks(
  saved: Reach,
  draft: ReachDraft,
  ids: readonly string[],
  on: boolean,
): ReachDraft {
  const picks = new Map(draft.picks);
  for (const id of ids) {
    if (saved.picked.has(id) === on) picks.delete(id);
    else picks.set(id, on);
  }
  return { ...draft, picks };
}

/** The draft with the choice for new workspaces made, on the same terms. */
export function withNewWorkspaces(saved: Reach, draft: ReachDraft, on: boolean): ReachDraft {
  return { ...draft, newWorkspaces: on === saved.newWorkspaces ? null : on };
}

/** What the page shows: the draft's changes over what is saved. */
export function draftedReach(saved: Reach, draft: ReachDraft): Reach {
  const picked = new Set(saved.picked);
  for (const [id, on] of draft.picks) {
    if (on) picked.add(id);
    else picked.delete(id);
  }
  return { mode: draft.mode, picked, newWorkspaces: draft.newWorkspaces ?? saved.newWorkspaces };
}

/** The write that takes `saved` to `wanted`, or null when there is none. */
export function reachChange(
  saved: Reach,
  wanted: Reach,
  listed: readonly ScopeWorkspace[],
): WorkspaceSelection | null {
  const all = wanted.mode === 'all';
  const moved = listed
    .map((w) => ({ id: w.id, on: all || wanted.picked.has(w.id) }))
    .filter(({ id, on }) => on !== saved.picked.has(id));
  const newWorkspaces = all || wanted.newWorkspaces;
  const change: WorkspaceSelection = {};
  if (moved.length > 0) change.workspaces = Object.fromEntries(moved.map(({ id, on }) => [id, on]));
  if (newWorkspaces !== saved.newWorkspaces) change.new_workspaces = newWorkspaces;
  return Object.keys(change).length > 0 ? change : null;
}

/** The checklist's order: the saved picks first, each part led by Home and
 *  then by last use. Read off what is saved, so ticking a box never moves its
 *  row. */
export function reachOrder(
  listed: readonly ScopeWorkspace[],
  saved: Reach,
  homeId?: string,
): ScopeWorkspace[] {
  return [...listed].sort(
    (a, b) =>
      Number(saved.picked.has(b.id)) - Number(saved.picked.has(a.id)) ||
      Number(b.id === homeId) - Number(a.id === homeId) ||
      (b.usedAt ?? '').localeCompare(a.usedAt ?? ''),
  );
}
