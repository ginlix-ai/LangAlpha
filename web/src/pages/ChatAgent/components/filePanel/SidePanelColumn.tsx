import type React from 'react';
import { AnimatePresence, motion } from '@/lib/framer';
import { DURATION, EASE_OUT } from '@/lib/motion';

const DIVIDER_WIDTH = 4; // px -- matches w-[4px] divider

/**
 * The file panel's column beside a view that is not a thread: it folds open
 * at its width behind a divider to drag, or on a phone, or where `cover`
 * says the view has no room beside it, slides in over the whole view.
 * Expanded, the panel lies over the view while the column keeps its width in
 * the row, so the panel stays the same element and a running app's iframe
 * does not reload.
 */
export function SidePanelColumn({ open, width, dragging, cover, expanded, onDividerMouseDown, children }: {
  open: boolean;
  width: number;
  dragging: boolean;
  /** Over the whole view, sliding in from its edge: a phone, or no room beside it. */
  cover: boolean;
  expanded: boolean;
  onDividerMouseDown: (e: React.MouseEvent) => void;
  children: React.ReactNode;
}) {
  return (
    <AnimatePresence>
      {open && (
        <motion.div
          // Each mode names every value the other animates, so a column
          // that changes mode while open (a window resized across the
          // line) keeps none of the other's.
          initial={cover ? { x: '100%', width: '100%', opacity: 1 } : { x: 0, width: 0, opacity: 0 }}
          animate={cover ? { x: 0, width: '100%', opacity: 1 } : { x: 0, width: width + DIVIDER_WIDTH, opacity: 1 }}
          exit={cover ? { x: '100%' } : { width: 0, opacity: 0 }}
          transition={{ duration: dragging ? 0 : DURATION.fold, ease: EASE_OUT }}
          className={cover ? 'flex overflow-hidden' : 'flex shrink-0 overflow-hidden'}
          style={cover ? { position: 'absolute', inset: 0, zIndex: 30 } : undefined}
          data-side-panel={cover ? 'cover' : 'beside'}
        >
          {!cover && !expanded && (
            <div
              className="w-[4px] bg-transparent hover:bg-foreground/20 cursor-col-resize shrink-0 transition-colors"
              onMouseDown={onDividerMouseDown}
            />
          )}
          <div
            className={expanded ? 'absolute inset-0 z-10' : 'shrink-0'}
            style={expanded ? undefined : { width: cover ? '100%' : width }}
          >
            {children}
          </div>
        </motion.div>
      )}
    </AnimatePresence>
  );
}
