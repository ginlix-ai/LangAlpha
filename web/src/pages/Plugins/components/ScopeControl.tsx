import { useId } from 'react';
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
import type { ScopeWorkspace } from '../utils/reach';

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
