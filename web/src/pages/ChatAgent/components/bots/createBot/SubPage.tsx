/**
 * A page of the New bot dialog (the look, Customize), which swaps the
 * dialog's body rather than growing it. Its heading takes focus as it opens;
 * Cancel and Done both go back to the name step. What Cancel puts back is
 * the dialog's to hold (it took it as the page opened), so Escape on the
 * page cancels the same way.
 */
import { useEffect, useRef, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';
import { DialogFooter } from '@/components/ui/dialog';
import { FIELD_LABEL } from './layout';

export function SubPage({ title, intro, onCancel, onDone, children }: {
  title: string;
  /** A line under the heading. */
  intro?: string;
  onCancel: () => void;
  onDone: () => void;
  children: ReactNode;
}) {
  const { t } = useTranslation();
  const headingRef = useRef<HTMLHeadingElement>(null);
  useEffect(() => headingRef.current?.focus(), []);
  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-col gap-1">
        <h3 ref={headingRef} tabIndex={-1} className={cn(FIELD_LABEL, 'outline-none')} style={{ color: 'var(--color-text-primary)' }}>
          {title}
        </h3>
        {intro && (
          <p className="text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>{intro}</p>
        )}
      </div>
      {children}
      <DialogFooter>
        <Button type="button" variant="ghost" onClick={onCancel}>
          {t('common.cancel')}
        </Button>
        <Button type="button" onClick={onDone}>
          {t('bots:create.doneLook')}
        </Button>
      </DialogFooter>
    </div>
  );
}
