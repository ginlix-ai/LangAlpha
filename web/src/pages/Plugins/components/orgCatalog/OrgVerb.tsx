import type { ButtonHTMLAttributes } from 'react';
import { buttonSlot } from '@/components/ui/button-class';
import { cn } from '@/lib/utils';

/** A quiet inline verb on an item's page: Make live, Roll back to this, Compare, Apply. */
export function OrgVerb({ className, ...props }: ButtonHTMLAttributes<HTMLButtonElement>) {
  return <button type="button" {...buttonSlot('ghost')} className={cn('org-verb tap-target', className)} {...props} />;
}
