import type React from 'react';
import { ArrowLeft, X } from 'lucide-react';
import { HeaderButton } from '@/components/mcp/McpPrimitives';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { useDriveContext } from '../driveContext';

/** The page's small icon buttons (back, more): the ghost button at the list's 28px. */
export const ICON_BUTTON = 'tap-target h-7 w-7 shrink-0 text-(--color-text-tertiary) hover:text-(--color-text-secondary)';

/**
 * An action in a pane's title row: a labelled button, or in a narrow pane
 * (`compact`: beside a file, or on a phone) a 30px square with its icon,
 * the label kept for a screen reader and as its title. A row passes one
 * `compact` to all its actions, so they drop their labels together and never
 * stand at two sizes side by side.
 */
export function PaneAction({ icon, label, compact, className, ...rest }: {
  icon: React.ComponentType<{ className?: string }>;
  label: string;
  compact: boolean;
} & Omit<React.ComponentProps<typeof HeaderButton>, 'icon' | 'children'>) {
  return (
    <HeaderButton
      icon={icon}
      title={compact ? label : undefined}
      className={cn(compact && 'w-[30px] justify-center px-0', className)}
      {...rest}
    >
      {compact ? <span className="sr-only">{label}</span> : label}
    </HeaderButton>
  );
}

export function BackButton({ label, onClick }: { label: string; onClick: () => void }) {
  return (
    <Button type="button" variant="ghost" size="icon" className={ICON_BUTTON} onClick={onClick} aria-label={label}>
      <ArrowLeft className="h-4 w-4" aria-hidden="true" />
    </Button>
  );
}

/**
 * Closes the file's pane, which gives the list its width back: the one thing
 * on the page that does, since moving about beside the pane keeps it open.
 */
export function ClosePane({ label }: { label: string }) {
  const { back } = useDriveContext();
  // The button goes with its pane: focus moves to the list's view switch first, or its first row in a
  // view held to one entry, which has no views, so a keyboard keeps its place.
  const close = (e: React.MouseEvent<HTMLButtonElement>) => {
    e.currentTarget.closest('.drive-shell')
      ?.querySelector<HTMLElement>('.drive-views [aria-current="page"], .drive-list .drive-row-main')
      ?.focus({ preventScroll: true });
    back();
  };
  return (
    <Button type="button" variant="ghost" size="icon" className={ICON_BUTTON} onClick={close} aria-label={label} title={label}>
      <X className="h-4 w-4" aria-hidden="true" />
    </Button>
  );
}

/**
 * The left pane's frame, shared by a folder, the memo list and the trash: a
 * title row with its actions and the host's, the views' row under it,
 * whatever sits under that, the scrolling body, and anything pinned at the
 * foot. The views have a row of their own so they stand in one place
 * whatever the title's length; in a narrow pane (`compact`) the actions end
 * that row and the title keeps its own. On the page the row starts
 * with the hidden sidebar's toggle; in the chat's panel the panel has its own.
 */
export function PaneFrame({
  title,
  back,
  views,
  actions,
  compact = false,
  below,
  children,
  foot,
  className,
  ...rest
}: {
  /** The pane's name: a string, or the space switcher (`SpaceTitle`). */
  title: React.ReactNode;
  back?: { label: string; onClick: () => void };
  /** Under the title: the switch between the Drive's views. */
  views?: React.ReactNode;
  actions?: React.ReactNode;
  /** A narrow pane: beside a file's pane, or one pane at a time. */
  compact?: boolean;
  /** Under the title row: crumbs, a subtitle, a confirmation. */
  below?: React.ReactNode;
  children: React.ReactNode;
  foot?: React.ReactNode;
} & Omit<React.HTMLAttributes<HTMLDivElement>, 'title'>) {
  const { host, pageAction } = useDriveContext();
  const acts = (actions || pageAction) && (
    <div className="drive-pane-actions">
      {actions}
      {pageAction}
    </div>
  );
  const actsUnder = !!views && compact;
  return (
    <div className={cn('drive-pane', className)} {...rest}>
      <div className="drive-pane-head">
        {/* A pane with no title (one held to a place in the space) has no title row unless something stands in it. */}
        {(title || host === 'page' || back || (acts && !actsUnder)) && (
          <div className="drive-pane-title-row">
            {host === 'page' && <SidebarReveal />}
            {back && <BackButton {...back} />}
            {title && <h1 className="drive-title">{title}</h1>}
            {!actsUnder && acts}
          </div>
        )}
        {views && (
          <div className="drive-pane-views-row">
            {views}
            {actsUnder && acts}
          </div>
        )}
        {below}
      </div>
      <div className="drive-pane-scroll">{children}</div>
      {foot}
    </div>
  );
}
