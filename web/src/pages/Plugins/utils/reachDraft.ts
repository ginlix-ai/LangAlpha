import type { ScopeWorkspace } from '../components/ScopeControl';
import { onlyInPlan, type WorkspaceToggle } from './scopeTargets';

/**
 * The workspaces a connector or a skill is on in, as its page edits them:
 * what is saved, what the reader has picked, and the writes between the two.
 */

export interface ReachDraft {
  /** `all` is every workspace, later ones included; `some` is `picked`. */
  mode: 'all' | 'some';
  picked: ReadonlySet<string>;
  /** Workspaces created later start with it on. */
  newWorkspaces: boolean;
}

export interface ReachChange {
  toggles: WorkspaceToggle[];
  /** Null when it already is what the draft asks, or cannot be set. */
  newWorkspaces: boolean | null;
}

/** Reads the saved deny-list as a draft. `newWorkspacesOn` is undefined on a
 *  server that predates the setting, where new workspaces always start on. */
export function savedReach(
  listed: readonly ScopeWorkspace[],
  disabledWorkspaceIds: readonly string[],
  newWorkspacesOn: boolean | undefined,
): ReachDraft {
  const off = new Set(disabledWorkspaceIds);
  const picked = new Set(listed.filter((w) => !off.has(w.id)).map((w) => w.id));
  const newWorkspaces = newWorkspacesOn !== false;
  return {
    mode: newWorkspaces && picked.size === listed.length ? 'all' : 'some',
    picked,
    newWorkspaces,
  };
}

/** The draft over the list as it is now: a workspace that joined the list since
 *  the reader last chose stays as it is saved, not unticked by its absence. */
export function withNewlyListed(
  draft: ReachDraft,
  seen: ReadonlySet<string>,
  saved: ReachDraft,
): ReachDraft {
  const joined = [...saved.picked].filter((id) => !seen.has(id));
  return joined.length > 0 ? { ...draft, picked: new Set([...draft.picked, ...joined]) } : draft;
}

/** The writes that take what is saved to `draft`. */
export function reachChange(
  draft: ReachDraft,
  listed: readonly ScopeWorkspace[],
  disabledWorkspaceIds: readonly string[],
  newWorkspacesOn: boolean | undefined,
): ReachChange {
  const ids = listed.map((w) => w.id);
  const all = draft.mode === 'all';
  const wantNew = all || draft.newWorkspaces;
  return {
    toggles: onlyInPlan(disabledWorkspaceIds, ids, all ? new Set(ids) : draft.picked),
    newWorkspaces: newWorkspacesOn === undefined || newWorkspacesOn === wantNew ? null : wantNew,
  };
}

/** The checklist's order: the saved picks first, each part led by Home and
 *  then by last use. Read off
 *  what is saved, so ticking a box never moves its row. */
export function reachOrder(
  listed: readonly ScopeWorkspace[],
  saved: ReachDraft,
  homeId?: string,
): ScopeWorkspace[] {
  return [...listed].sort(
    (a, b) =>
      Number(saved.picked.has(b.id)) - Number(saved.picked.has(a.id)) ||
      Number(b.id === homeId) - Number(a.id === homeId) ||
      (b.usedAt ?? '').localeCompare(a.usedAt ?? ''),
  );
}
