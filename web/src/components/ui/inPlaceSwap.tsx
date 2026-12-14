import React from 'react';
import { cn } from '@/lib/utils';

interface InPlaceSwapProps {
  /** Which of the two shows: `to` when true. */
  swapped: boolean;
  from: React.ReactNode;
  to: React.ReactNode;
  /** Shrink what leaves and grow what arrives, for an icon; a label only fades. */
  scale?: boolean;
  className?: string;
}

/**
 * Two states of one control, both kept mounted in one cell, so the cell is
 * always as wide as the wider of them and the control never changes size as it
 * swaps. The one not shown is hidden and inert like a leaving layer, for good.
 * CSS transitions rather than framer, since nothing mounts or unmounts.
 * Nothing animates on mount.
 */
export function InPlaceSwap({ swapped, from, to, scale = false, className }: InPlaceSwapProps): React.ReactElement {
  const layer = (shown: boolean, content: React.ReactNode) => (
    <span
      aria-hidden={shown ? undefined : true}
      inert={!shown}
      className={cn(
        'col-start-1 row-start-1 inline-flex items-center gap-1 transition-[opacity,scale] ease-out',
        shown ? 'duration-quick' : 'duration-exit',
      )}
      style={{ opacity: shown ? 1 : 0, scale: scale && !shown ? 0.8 : 1 }}
    >
      {content}
    </span>
  );
  return (
    <span className={cn('inline-grid items-center', className)}>
      {layer(!swapped, from)}
      {layer(swapped, to)}
    </span>
  );
}
