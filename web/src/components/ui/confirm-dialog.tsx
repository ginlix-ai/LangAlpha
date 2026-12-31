import React from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from './button';
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from './dialog';
import { lastInputWasPointer } from '@/lib/inputModality';
import { cn } from '@/lib/utils';
import './confirm-dialog.css';

interface ConfirmDialogProps {
  open: boolean;
  title: string;
  message: string;
  confirmLabel?: string;
  /** The button that answers no; Cancel unless the question names what staying does. */
  cancelLabel?: string;
  onConfirm?: () => void | Promise<void>;
  onOpenChange?: (open: boolean) => void;
  /** Open on the confirm button, so Enter confirms as a native confirm() does. */
  focusConfirm?: boolean;
  /** `page` sets it on the page's ground, as the dashboard's windows are. Other
   *  surfaces keep the elevated fill until the floating surfaces converge. */
  surface?: 'elevated' | 'page';
}

/**
 * Reusable confirmation dialog. Uses color tokens only.
 */
function ConfirmDialog({ open, title, message, confirmLabel, cancelLabel, onConfirm, onOpenChange, focusConfirm = false, surface = 'elevated' }: ConfirmDialogProps) {
  const { t } = useTranslation();
  const confirmRef = React.useRef<HTMLButtonElement>(null);
  // Radix hands focus back to a Dialog.Trigger, and this dialog opens from
  // state without one, so it hands focus back to what held it itself.
  const returnFocusRef = React.useRef<HTMLElement | null>(null);
  const [pending, setPending] = React.useState(false);
  const handleConfirm = async () => {
    setPending(true);
    try {
      if (onConfirm) await onConfirm();
    } finally {
      setPending(false);
    }
    onOpenChange?.(false);
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent
        className={cn('sm:max-w-sm border', surface === 'page' && 'dash-form')}
        style={surface === 'page' ? undefined : { backgroundColor: 'var(--color-shell-float, var(--color-bg-elevated))', borderColor: 'var(--color-shell-edge, var(--color-border-elevated))' }}
        onOpenAutoFocus={(e) => {
          returnFocusRef.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
          if (!focusConfirm) return;
          e.preventDefault();
          confirmRef.current?.focus();
        }}
        onCloseAutoFocus={(e) => {
          // After a click DialogContent keeps focus off, as for every overlay.
          if (lastInputWasPointer()) return;
          e.preventDefault();
          returnFocusRef.current?.focus();
        }}
      >
        <DialogHeader>
          <DialogTitle className="title-font" style={{ color: 'var(--color-text-primary)' }}>
            {title}
          </DialogTitle>
          <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>{message}</p>
        </DialogHeader>
        <DialogFooter>
          <Button variant="ghost" onClick={() => onOpenChange?.(false)}>
            {cancelLabel || t('common.cancel')}
          </Button>
          {/* A second press would send what the first is still doing. */}
          <Button ref={confirmRef} onClick={handleConfirm} disabled={pending}>
            {confirmLabel || t('common.delete')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

export default ConfirmDialog;
