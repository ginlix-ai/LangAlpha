import type { KeyboardEvent } from 'react';
import { Pin } from 'lucide-react';

import { useTranslation } from 'react-i18next';

import { CardMenu } from './CardMenu';
import { SkeletonBar } from '@/components/ui/skeleton';
import { useWorkspaceText } from '@/hooks/useWorkspaceLabel';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useLocale } from '@/hooks/useLocale';
import { relativeTime } from '@/lib/format';
import type { Computer } from '@/types/api';

import { WorkspaceMenuItems } from '../workspaceActions';
import type { CardDrag } from './CardGrid';
import { CARD_BODY, CARD_FILL, CARD_SURFACE } from './cardSurface';
import { MachineSummary } from './MachineSummary';
import type { WorkspaceRecord } from './types';
import './WorkspaceCard.css';

interface WorkspaceCardProps {
  workspace: WorkspaceRecord;
  /** The machine this workspace lives on, given only when the cards sit on
   *  more than one: otherwise every card would name the same machine. */
  computer?: Computer | null;
  /** Whether that machine is the Mac this desktop app runs on. */
  isThisMac?: boolean;
  /** The clock the relative times read from, one for the whole grid. */
  now: number;
  onSelect: (wsId: string, name?: string, status?: string) => void;
  onTogglePin: (workspace: WorkspaceRecord) => void;
  onRenameStart: (workspace: WorkspaceRecord) => void;
  /** Open the Computers dialog on this card's machine. */
  onOpenComputer?: (computerId: string) => void;
  onDuplicate: (workspace: WorkspaceRecord) => void;
  onMove?: (workspace: WorkspaceRecord) => void;
  onDelete: (workspace: WorkspaceRecord) => void;
  prefetchThreads?: (wsId: string) => void;
  /** From the grid: whether and by what the card drags, and how it is drawn mid-drag. */
  drag?: CardDrag;
}

const RESTING: CardDrag = { state: 'resting', dragging: false, held: false };

// The lifted copy passes over other cards, so it is never see-through: the
// open styles, whose card is unfilled, lift it on the page's ground, and the
// card's own translucent fill blurs what is behind it. Only the lifted copy
// blurs: a resting card has the flat page behind it, and a backdrop filter is
// a compositor surface per card, which Electron on macOS drew stale over a
// dialog open above the gallery.
const LIFTED_SURFACE = {
  ...CARD_SURFACE,
  background: `var(--color-shell-float, ${CARD_FILL})`,
  backdropFilter: 'blur(8px)',
  WebkitBackdropFilter: 'blur(8px)',
} as const;

/**
 * A workspace in the gallery grid: its name and when it was last used, its
 * description, and the machine it lives on when there is more than one. Home
 * is not a card; the gallery draws it as the strip above the grid.
 */
export function WorkspaceCard({
  workspace,
  computer,
  isThisMac = false,
  now,
  onSelect,
  onTogglePin,
  onRenameStart,
  onOpenComputer,
  onDuplicate,
  onMove,
  onDelete,
  prefetchThreads,
  drag = RESTING,
}: WorkspaceCardProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const isMobile = useIsMobile();
  const text = useWorkspaceText()(workspace);
  // When it was last used, the time the Recent order sorts on, whatever order
  // is picked: `updated_at` alone moves on a rename, pin or reorder. An
  // unreadable timestamp reads as no timestamp, not as "now".
  const when = relativeTime(workspace.last_activity_at ?? workspace.updated_at, locale, now);

  const open = () => onSelect(workspace.workspace_id, text.name, workspace.status);
  const { handle, state, dragging } = drag;
  const lifted = state === 'lifted';
  const placeholder = state === 'placeholder';

  // Enter opens the card, as it opens a link. Space is the drag's when the
  // card can drag (the sensor's own handler runs first and takes it), and
  // opens the card when it cannot, as it presses any button. A card held
  // still for a moment (a drop saving, the list being read) can still drag,
  // so Space stays the drag's and does nothing: a keyboard user who drops
  // one card and reaches for the next must not open it instead.
  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    handle?.props.onKeyDown?.(e);
    if (e.defaultPrevented || e.target !== e.currentTarget || drag.dragging) return;
    if (e.key === 'Enter' || (!handle && !drag.held && e.key === ' ')) {
      e.preventDefault();
      open();
    } else if (drag.held && e.key === ' ') {
      e.preventDefault();
    }
  };

  return (
    <div
      className="relative group h-full"
      data-testid={lifted ? 'workspace-card-lifted' : 'workspace-card'}
      data-drag-state={state === 'resting' ? undefined : state}
      onMouseEnter={!isMobile ? () => prefetchThreads?.(workspace.workspace_id) : undefined}
    >
      {/* What rises under the pointer: the card and its menu together, so the
          menu stays in its corner and a pointer on it keeps the card up.
          Mid-drag the cards hold still; only the lifted copy moves. */}
      <div className={`relative h-full rounded-xl${state === 'resting' && !dragging ? ' hover-lift' : ''}`}>
        <div
          role="button"
          tabIndex={0}
          aria-label={text.name}
          {...handle?.props}
          ref={handle?.ref}
          onKeyDown={onKeyDown}
          onClick={open}
          className={[
            CARD_BODY,
            lifted
              ? 'cursor-grabbing scale-[1.02] shadow-xl'
              : 'cursor-pointer press',
            // A held finger lifts the card, so it must not also select its text
            // or raise the system's callout.
            handle ? 'touch-manipulation select-none [-webkit-touch-callout:none]' : '',
            // The slot the lifted card left: its outline, and nothing in it.
            placeholder ? '[&>*]:invisible' : '',
          ].filter(Boolean).join(' ')}
          style={placeholder ? {
            background: 'transparent',
            border: '1.5px dashed var(--color-border-default)',
          } : lifted ? LIFTED_SURFACE : CARD_SURFACE}
        >
          {/* Where the menu always shows (a touch screen), the row leaves it its
              corner and the time sits clear of it. */}
          <div className="pf-card-head flex items-start gap-2 min-w-0 pointer-coarse:pr-9 max-md:pr-9">
            {workspace.is_pinned && (
              <Pin className="mt-1 h-3.5 w-3.5 shrink-0 rotate-45" style={{ color: 'var(--color-text-tertiary)' }} />
            )}
            {/* One line at every width, so every card is the same height. */}
            <div data-bracket="title" className="pf-card-title font-medium flex-1 min-w-0 line-clamp-1 break-words" style={{ color: 'var(--color-text-primary)' }} title={text.name}>
              <span className="pf-card-name">{text.name}</span>
            </div>
            {when && (
              // Under a mouse the menu takes this corner on hover, so the time
              // steps aside rather than sitting under it.
              <span
                className={`pf-card-meta shrink-0 pt-0.5 text-xs whitespace-nowrap transition-opacity duration-quick${state === 'resting' ? ' md:pointer-fine:group-hover:opacity-0 md:pointer-fine:group-focus-within:opacity-0' : ''}`}
                style={{ color: 'var(--color-text-tertiary)' }}
              >
                {when}
              </span>
            )}
          </div>
          {/* The description always holds two lines, filled or not, so every
              card is the same height and the machine line sits level. */}
          <div className="pf-card-body text-sm line-clamp-2 min-h-[2lh]" style={{ color: 'var(--color-text-tertiary)' }}>
            {text.description}
          </div>
          {computer && (
            <div className="mt-auto pt-2.5">
              <MachineSummary computer={computer} isThisMac={isThisMac} onOpen={onOpenComputer} />
            </div>
          )}
        </div>

        {/* Outside the clickable card, and so outside the drag handle: a menu
            item's click would otherwise bubble (through the portal) into opening
            the workspace, and a press on the button into a drag. Under a mouse
            it shows on hover; on a touch screen it stays, at the far right. */}
        {state === 'resting' && (
          <CardMenu label={t('workspace.options')}>
            <WorkspaceMenuItems
              workspace={workspace}
              onTogglePin={onTogglePin}
              onRename={onRenameStart}
              onDuplicate={onDuplicate}
              onMove={onMove}
              onDelete={onDelete}
            />
          </CardMenu>
        )}
      </div>
    </div>
  );
}

/**
 * A card's place while the list is read: the card's box with its name and the
 * two description lines it always holds, so the grid it stands in is the
 * grid the cards land in.
 */
export function WorkspaceCardSkeleton({ index = 0 }: { index?: number }) {
  return (
    <div className={CARD_BODY} style={CARD_SURFACE} data-testid="workspace-card-skeleton" aria-hidden="true">
      <div className="font-medium">
        <SkeletonBar style={{ width: `${36 + (index % 3) * 12}%` }} />
      </div>
      <div className="text-sm min-h-[2lh]">
        <SkeletonBar className="w-11/12" />
        <br />
        <SkeletonBar style={{ width: `${45 + ((index + 1) % 3) * 15}%` }} />
      </div>
    </div>
  );
}

export default WorkspaceCard;
