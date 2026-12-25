import { useId } from 'react';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { ArrowRightLeft, ChevronDown, FolderOpen, Globe } from 'lucide-react';
import {
  DropdownMenu,
  DropdownMenuTrigger,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSub,
  DropdownMenuSubTrigger,
  DropdownMenuSubContent,
} from '@/components/ui/dropdown-menu';
import { scopeOff } from '../utils/scopeOff';

/**
 * Where a skill or a connector reaches, in the words every badge and cell
 * uses, and the control on a skill that lives in one workspace.
 *
 * Tier is a property (every workspace vs one workspace) changed only by an
 * explicit move. An every-workspace row's workspaces are a deny-list, chosen
 * on its own page (`WorkspaceReach`), which never changes tier.
 */

export interface ScopeWorkspace {
  id: string;
  name: string;
  /** When it was last used, for a list that leads with the recent ones. */
  usedAt?: string | null;
}

/**
 * Whether a row's per-workspace switches are locked, from its *effective*
 * state.
 *
 * A workspace can add a deny-marker for anything, but removing one goes
 * through a re-enable that 409s whenever the account tier already subtracts
 * the row -- by its own switch, or by the package that ships it being off.
 * Reading only `enabled` leaves an interactive control that can make a change
 * it cannot take back, so the two conditions live together here rather than
 * being restated at each call site, where one of them kept being forgotten.
 */
export function scopeLocked(row: {
  enabled?: boolean | null;
  plugin_enabled?: boolean | null;
}): boolean {
  return scopeOff(row) !== null;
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
 * next workspace a server it will not have. `undefined` is a backend that
 * predates the setting, where every row still inherited.
 */
export function readChecklist(
  workspaces: ScopeWorkspace[],
  disabledWorkspaceIds: string[] = [],
  homeWorkspace?: ScopeWorkspace,
  newWorkspacesOn?: boolean,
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
  if (newWorkspacesOn !== false) {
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

/**
 * A workspace's own skill: names the workspace, and moves the skill to another
 * one or to all of them. A move changes where the row lives, so the menu opens
 * on the one place it lives now, which each move below widens or trades.
 */
export function ScopeControl({
  workspaces,
  scopeWorkspaceId,
  moveToAllBlockedReason = null,
  busy = false,
  loading = false,
  onMove,
}: {
  workspaces: ScopeWorkspace[];
  scopeWorkspaceId: string;
  /** Blocks only the move-to-all-workspaces destination (e.g. a shadowing
   * row whose name is known to collide there); workspace targets stay
   * offered. */
  moveToAllBlockedReason?: string | null;
  busy?: boolean;
  /** `workspaces` has not arrived yet: the pill waits rather than name none. */
  loading?: boolean;
  onMove: (toWorkspaceId: string | null) => void;
}) {
  const { t } = useTranslation();
  const moveId = useId();
  if (loading) return null;
  const name =
    workspaces.find((w) => w.id === scopeWorkspaceId)?.name ?? t('plugins:scope.unknownWorkspace');
  const moveTargets = workspaces.filter((w) => w.id !== scopeWorkspaceId);

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          type="button"
          disabled={busy}
          aria-label={t('plugins:scope.triggerAria', { scope: name })}
          title={name}
          className="inline-flex items-center gap-1 px-2 py-1 text-[0.6875rem] rounded-md transition-colors hover:bg-(--color-bg-hover) disabled:opacity-50 disabled:hover:bg-transparent whitespace-nowrap max-w-[12rem]"
          style={{ color: 'var(--color-text-secondary)', border: '1px solid var(--color-border-muted)' }}
        >
          <FolderOpen className="h-3 w-3 shrink-0" />
          <span className="truncate">{name}</span>
          <ChevronDown className="h-3 w-3 shrink-0" />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <div role="group" aria-labelledby={moveId}>
          <DropdownMenuLabel id={moveId} className="max-w-[16rem] whitespace-normal">
            {t('plugins:scope.onlyIn', { name })}
          </DropdownMenuLabel>
          {moveToAllBlockedReason !== null ? (
            <DropdownMenuItem disabled>
              <Globe className="h-3.5 w-3.5 mr-2" />
              <span className="max-w-[16rem] whitespace-normal">{moveToAllBlockedReason}</span>
            </DropdownMenuItem>
          ) : (
            <DropdownMenuItem disabled={busy} onSelect={() => onMove(null)}>
              <Globe className="h-3.5 w-3.5 mr-2" />
              {t('plugins:scope.moveToAll')}
            </DropdownMenuItem>
          )}
          {moveTargets.length > 0 && (
            <DropdownMenuSub>
              <DropdownMenuSubTrigger>
                <ArrowRightLeft className="h-3.5 w-3.5 mr-2" />
                {t('plugins:scope.moveToAnother')}
              </DropdownMenuSubTrigger>
              <DropdownMenuSubContent>
                {moveTargets.map((ws) => (
                  <DropdownMenuItem key={ws.id} disabled={busy} onSelect={() => onMove(ws.id)}>
                    <span className="truncate">{ws.name}</span>
                  </DropdownMenuItem>
                ))}
              </DropdownMenuSubContent>
            </DropdownMenuSub>
          )}
        </div>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
