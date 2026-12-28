import type { TFunction } from 'i18next';

/**
 * Where a skill or a connector reaches, in the words every badge and cell
 * uses.
 *
 * Tier is a property (every workspace vs one workspace) changed only by an
 * explicit move (`ScopeControl`). An every-workspace row's workspaces are a
 * deny-list, chosen on its own page (`WorkspaceReach`), which never changes
 * tier.
 */

export interface ScopeWorkspace {
  id: string;
  name: string;
  /** When it was last used, for a list that leads with the recent ones. */
  usedAt?: string | null;
}

export type ScopeReach =
  | { kind: 'all' }
  | { kind: 'allExcept'; count: number }
  | { kind: 'none' }
  | { kind: 'only'; name: string }
  | { kind: 'some'; count: number };

/**
 * The checklist a user-tier row offers, the workspaces in it that switched the
 * row off, and the reach that follows, in one pass so the badge, the menu and
 * every cell that names a reach cannot read them differently. Only listed
 * workspaces count as off: a stale disable for a deleted one would otherwise
 * inflate "except N".
 *
 * A row new workspaces start with reads as the deny-list it is: all
 * workspaces, less the ones that switched it off. A row they start without
 * reads as the list of workspaces it is actually on in, Home included when
 * the checklist offers it, because "All workspaces" there would promise the
 * next workspace a server it will not have.
 */
export function readChecklist(
  workspaces: ScopeWorkspace[],
  disabledWorkspaceIds: string[] = [],
  homeWorkspace?: ScopeWorkspace,
  newWorkspacesOn = true,
): {
  checklist: ScopeWorkspace[];
  disabled: ReadonlySet<string>;
  active: ScopeWorkspace[];
  reach: ScopeReach;
} {
  const checklist = homeWorkspace ? [...workspaces, homeWorkspace] : workspaces;
  const disabled = new Set(disabledWorkspaceIds);
  const active = checklist.filter((w) => !disabled.has(w.id));
  const off = checklist.length - active.length;
  let reach: ScopeReach;
  if (newWorkspacesOn) {
    reach = off > 0 ? { kind: 'allExcept', count: off } : { kind: 'all' };
  } else if (active.length === 0) {
    reach = { kind: 'none' };
  } else if (active.length === 1) {
    reach = { kind: 'only', name: active[0].name };
  } else {
    reach = { kind: 'some', count: active.length };
  }
  return { checklist, disabled, active, reach };
}

/** A reach in the words the badge uses, which every cell naming one repeats. */
export function reachText(t: TFunction, reach: ScopeReach): string {
  switch (reach.kind) {
    case 'all':
      return t('plugins:scope.allWorkspaces');
    case 'allExcept':
      return t('plugins:scope.allExcept', { count: reach.count });
    case 'none':
      return t('plugins:scope.noWorkspaces');
    case 'only':
      return t('plugins:scope.onlyIn', { name: reach.name });
    case 'some':
      return t('plugins:scope.someWorkspaces', { count: reach.count });
  }
}
