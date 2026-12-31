/** What can be done to a whole computer, behind the three dots of its details. */
import { useId, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { Archive, Ellipsis, FolderOutput, House, Pencil, Trash2, Undo2, type LucideIcon } from 'lucide-react';

import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { useLocale } from '@/hooks/useLocale';
import { monthDay } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';

import { isComputerMoveRunning } from '../hooks/useComputerMove';
import { homeEligibility, isComputerPreparing, statusIsConnection } from '../utils/computerStatus';
import type { MachineActions } from './computerParts';
import { providerIsOwnMachine } from './providerUi';
import { activeSpecChange } from './specChangeUi';

type Translate = ReturnType<typeof useTranslation>['t'];

export function ComputerMenu({ computer, actions, onRename }: { computer: Computer; actions: MachineActions; onRename: () => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const renaming = useRef(false);
  const specChange = !!activeSpecChange(computer);
  const moving = isComputerMoveRunning(computer.move);
  // A hosted primary is kept, so it offers no Remove at all. Every other
  // computer offers it, held while the server would refuse, with the reason
  // under it; on a primary the user brings the confirmation asks where Home
  // goes. Workspaces on it do not hold it: the confirmation offers to delete them.
  const removable = !computer.is_primary || providerIsOwnMachine(computer.kind);
  const removeHeld = removeBlock(computer, actions.powerBusy);
  // Backup off is not held here: the confirmation offers to turn it on.
  const home = homeEligibility(computer);
  // Make primary asked with the create, which the server could not apply:
  // said here, under the item that asks again.
  const dropped = computer.make_primary?.state === 'dropped' ? computer.make_primary : null;

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button className="computer-more" type="button" data-open="manage" aria-label={t('computers:computer.page.manage')}>
          <Ellipsis size={19} />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-64" onCloseAutoFocus={(event) => {
        if (!renaming.current) return;
        // Once the menu has let go of focus, or it would take it back from the field.
        renaming.current = false;
        event.preventDefault();
        onRename();
      }}>
        <Action icon={Pencil} label={t('computers:computer.rename')} onSelect={() => { renaming.current = true; }} />
        {!computer.is_primary && (
          <Action icon={House} label={t('computers:computer.makePrimary.button')} onSelect={actions.makePrimary}
            disabled={actions.makePrimaryHeld || specChange || moving || home.held !== null}
            detail={actions.movingHome ? t('computers:computer.makePrimary.movingHome')
              : home.held === 'unreachable' ? t('computers:computer.makePrimary.unreachable')
                : dropped && t('computers:computer.makePrimary.dropped', { name: computer.name, reason: dropped.error?.message ?? '' }).trim()} />
        )}
        <DropdownMenuSeparator />
        <Action icon={FolderOutput} label={t('computers:computer.move.entry')} onSelect={() => actions.move()}
          disabled={!computer.provider_ref || specChange || computer.status === 'deleted'}
          detail={computer.provider_ref ? null : t('computers:computer.move.neverStarted')} />
        {computer.kept && !moving && (
          <Action icon={Undo2} label={t('computers:computer.move.entryBack')} onSelect={() => actions.move(true)} disabled={specChange}
            detail={t('computers:computer.move.oldKept', { date: monthDay(new Date(computer.kept.until), locale) })} />
        )}
        {computer.kind === 'daytona' && computer.status === 'stopped' && computer.provider_ref && (
          <Action icon={Archive} label={t('computers:computer.overview.archive')} onSelect={() => actions.power('archive')}
            disabled={actions.powerBusy || specChange || moving} />
        )}
        {removable && (
          <>
            <DropdownMenuSeparator />
            <Action icon={Trash2} label={t('computers:computer.remove')} onSelect={actions.remove} destructive
              disabled={!!removeHeld} detail={removeHeld && removeBlockHint(t, removeHeld, computer)} />
          </>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** One thing to do and, under it, why it is held or what it leads to. */
function Action({ icon: Icon, label, detail, disabled, destructive, onSelect }: {
  icon: LucideIcon; label: string; detail?: string | null; disabled?: boolean; destructive?: boolean; onSelect: () => void;
}) {
  const id = useId();
  // Held, the item fades and its reason does not.
  const faded = disabled ? 'opacity-50' : undefined;
  return (
    <DropdownMenuItem variant={destructive ? 'destructive' : 'default'} className="items-start data-disabled:opacity-100"
      disabled={disabled} onSelect={onSelect} aria-labelledby={id} aria-describedby={detail ? `${id}-detail` : undefined}>
      <Icon aria-hidden="true" className={cn('mt-0.5 h-4 w-4 shrink-0', faded)} />
      <span className="flex min-w-0 flex-col">
        <span id={id} className={faded}>{label}</span>
        {detail && <span id={`${id}-detail`} className="text-xs text-(--color-text-secondary)">{detail}</span>}
      </span>
    </DropdownMenuItem>
  );
}

/** Why Remove is held, null when the server would take the request. */
type RemoveBlock = 'moving' | 'specChange' | 'starting' | 'stopping' | 'busy';

function removeBlock(computer: Computer, busy: boolean): RemoveBlock | null {
  if (isComputerPreparing(computer)) return 'starting';
  if (isComputerMoveRunning(computer.move)) return 'moving';
  if (activeSpecChange(computer)) return 'specChange';
  if (computer.status === 'creating' || computer.status === 'starting') return 'starting';
  if (computer.status === 'stopping') return 'stopping';
  // A power request in flight lands as 'starting' or 'stopping' a moment
  // later, and a removed row is about to leave the list: neither needs words.
  if (busy || computer.status === 'deleted') return 'busy';
  return null;
}

/** The line under a held Remove. */
function removeBlockHint(t: Translate, block: RemoveBlock, computer: Pick<Computer, 'kind'>): string | null {
  switch (block) {
    case 'moving':
      return t('computers:computer.removeBlocked.moving');
    case 'specChange':
      return t('computers:computer.removeBlocked.specChange', 'You can remove it once the spec change finishes.');
    case 'starting':
      return statusIsConnection(computer)
        ? t('computers:computer.removeBlocked.connecting', 'You can remove it once it has connected.')
        : t('computers:computer.removeBlocked.starting', 'You can remove it once it has started.');
    case 'stopping':
      return statusIsConnection(computer)
        ? t('computers:computer.removeBlocked.disconnecting', 'You can remove it once it has disconnected.')
        : t('computers:computer.removeBlocked.stopping', 'You can remove it once it has stopped.');
    default:
      return null;
  }
}
