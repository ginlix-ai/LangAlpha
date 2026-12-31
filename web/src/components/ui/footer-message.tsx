import type React from 'react';
import { cn } from '@/lib/utils';

/** What the message is: why a press went nowhere, or what one waits for. */
export type MessageTone = 'refusal' | 'status';

/**
 * What stopped a dialog's last press, at the buttons it is about: where
 * `ModalShell` and `DialogFooter` put their `message`. A sentence stands beside
 * the buttons, so nothing moves as it lands, and above them only where the
 * panel is too narrow for both. Anything more than a sentence (a list, a way
 * out of its own) takes the width above them. However long, it scrolls in
 * itself before it takes the dialog.
 */
export function FooterMessage({ id, tone = 'refusal', children, className }: {
  id?: string;
  tone?: MessageTone;
  children: React.ReactNode;
  className?: string;
}) {
  return (
    <div
      id={id}
      role={tone === 'status' ? 'status' : 'alert'}
      data-slot="dialog-message"
      className={cn(
        'max-h-[40dvh] min-w-0 overflow-y-auto text-left text-xs leading-4 text-pretty wrap-break-word',
        tone === 'status' ? 'text-(--color-text-secondary)' : 'text-(--color-icon-danger)',
        typeof children === 'string' ? 'sm:flex-[999_1_12rem]' : 'sm:basis-full',
        className,
      )}
    >
      {children}
    </div>
  );
}
