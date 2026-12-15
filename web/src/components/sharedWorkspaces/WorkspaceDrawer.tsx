import type { ReactNode } from 'react';
import { DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog';

export function WorkspaceDrawer({ title, description, children, footer, onClosed }: {
  title: string;
  description: string;
  children: ReactNode;
  footer?: ReactNode;
  onClosed?: () => void;
}) {
  return (
    <DialogContent
      variant="drawer"
      onCloseAutoFocus={onClosed}
      className="pt-[env(safe-area-inset-top)] pb-[env(safe-area-inset-bottom)]"
      style={{ backgroundColor: 'var(--color-shell-float, var(--color-bg-page))', borderColor: 'var(--color-shell-edge, var(--color-border-muted))' }}
    >
      <DialogHeader className="shrink-0 border-b border-(--color-border-muted) px-4 py-4 text-left md:px-6 md:py-5">
        <DialogTitle className="pr-10 leading-6">{title}</DialogTitle>
        <DialogDescription className="wrap-anywhere">{description}</DialogDescription>
      </DialogHeader>
      {/* Keep the scrollbar in the padding, even as teams and Drive rows appear. */}
      <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain px-4 py-4 md:py-5 [overflow-anchor:none] [scrollbar-gutter:stable] supports-[scrollbar-gutter:stable]:pr-[calc(1rem-var(--scrollbar-size))] md:px-6 md:supports-[scrollbar-gutter:stable]:pr-[calc(1.5rem-var(--scrollbar-size))]">
        {children}
      </div>
      {footer && (
        <div className="flex shrink-0 flex-col gap-3 border-t border-(--color-border-muted) px-4 py-3 md:px-6 md:py-4">
          {footer}
        </div>
      )}
    </DialogContent>
  );
}
