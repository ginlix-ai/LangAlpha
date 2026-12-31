import type React from 'react';
import { ChevronRight } from 'lucide-react';

import { cn } from '@/lib/utils';

/**
 * The mark of something that opens in place: it points right while shut and
 * turns down once open (DESIGN.md § Arrows). The button around it is the caller's
 * and says `aria-expanded`; the box it opens is a `Disclosure`.
 *
 * It turns over the fold's own time, so it and the box it opens arrive
 * together. The drawing turns inside its box: a turning box is wider at its
 * corners, and at a row's end that made the page scroll sideways for a moment.
 * `className` places and sizes it; the turn is never the caller's.
 * In a `<details>` summary, which keeps its own state, `open` is `"details"`.
 */
export function FoldArrow({ open, className, style }: {
  open: boolean | 'details';
  className?: string;
  style?: React.CSSProperties;
}) {
  return (
    <ChevronRight
      aria-hidden="true"
      data-slot="fold-arrow"
      className={cn(
        'size-3.5 shrink-0 transition-[opacity,color] duration-fold ease-out',
        '[&>path]:origin-center [&>path]:transition-[rotate] [&>path]:duration-fold [&>path]:ease-out',
        // eslint-disable-next-line no-restricted-syntax -- the one place it turns
        open === 'details' ? '[details[open]>summary_&>path]:rotate-90' : open && '[&>path]:rotate-90',
        className,
      )}
      style={style}
    />
  );
}
