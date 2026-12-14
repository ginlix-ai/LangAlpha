/** The New bot dialog's shared look: its fill, its labels, its buttons. */
import type { ReactNode } from 'react';
import { DialogFooter } from '@/components/ui/dialog';

export const FIELD_LABEL = 'text-[0.8125rem] font-medium';
export const DIALOG_FILL = 'var(--color-shell-float, var(--color-bg-page))';
/** A small text control set quiet beside a label, as Customize is. */
export const QUIET_CONTROL = 'tap-target inline-flex shrink-0 items-center rounded-sm text-xs font-medium transition-colors hover:text-(--color-text-primary)';

/**
 * The dialog's buttons, held at the bottom of its scrolling body so a long
 * form (Customize open, a short screen) never puts them out of reach. It
 * reaches over the body's bottom padding, which it covers in the dialog's
 * own fill.
 */
export function StickyFooter({ children }: { children: ReactNode }) {
  return (
    <DialogFooter
      className="sticky bottom-[-1.5rem] z-1 -mb-6 gap-2 pt-3 pb-6"
      style={{ backgroundColor: DIALOG_FILL }}
    >
      {children}
    </DialogFooter>
  );
}
