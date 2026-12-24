/**
 * The look every tray chip shares, apart from the faces' table
 * (`trayFaces`), so a pack's chip can draw with it without importing the
 * table its own chip joins.
 */
import { cn } from '@/lib/utils';

// A chip is an outline on the page's own color: it reads as unfilled, and it
// is still opaque, since the transcript scrolls under the tray. In the
// composer's own strip (`data-strip`) the chips are items on its surface
// instead: no edge of their own, a wash on hover.
export const CHIP = cn(
  'inline-flex h-5 max-w-full items-center gap-1.5 rounded-full border border-(--color-border-default) bg-(--color-bg-page) px-2 text-[0.71875rem] leading-none text-(--color-text-tertiary)',
  'group-data-strip:rounded-md group-data-strip:border-0 group-data-strip:bg-transparent group-data-strip:px-1.5',
);
export const CHIP_BUTTON = cn(
  CHIP,
  'tap-target cursor-pointer outline-hidden transition-colors hover:bg-(--color-bg-elevated) hover:text-(--color-text-secondary) focus-visible:ring-2 focus-visible:ring-ring',
  'data-[state=open]:bg-(--color-bg-elevated) data-[state=open]:text-(--color-text-primary)',
  'group-data-strip:hover:bg-(--color-bg-hover) group-data-strip:data-[state=open]:bg-(--color-bg-hover)',
);
