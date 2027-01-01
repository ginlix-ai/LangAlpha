import React from 'react';
import { cn } from '@/lib/utils';
import { buttonSlot } from '@/components/ui/button-class';

const HEADER_BUTTON = {
  primary:
    'text-(color:--color-btn-primary-text) bg-(color:--color-btn-primary-bg) disabled:opacity-50',
  secondary:
    'text-(color:--color-text-secondary) border-(color:--color-border-muted) disabled:opacity-50',
  ghost: 'text-(color:--color-text-tertiary) hover:bg-foreground/10 disabled:opacity-50 disabled:hover:bg-transparent',
};

/** Header action button: `primary` (Add), `secondary` (Import), `ghost` (links).
 *  Its colors are classes, so a caller's `className` can restyle a state. */
export function HeaderButton({
  variant = 'secondary',
  icon: Icon,
  className,
  children,
  ...props
}: {
  variant?: keyof typeof HEADER_BUTTON;
  icon?: React.ComponentType<{ className?: string }>;
  children: React.ReactNode;
} & React.ButtonHTMLAttributes<HTMLButtonElement>) {
  return (
    <button
      type="button"
      {...buttonSlot(variant === 'primary' ? 'default' : variant === 'secondary' ? 'outline' : 'ghost')}
      className={cn(
        // One height, the Button's `compact`, icon alone or with words, so
        // whatever stands in one header is as tall as its neighbours.
        'inline-flex h-8 shrink-0 items-center gap-1.5 whitespace-nowrap px-3 text-xs rounded-md border border-transparent transition-colors',
        HEADER_BUTTON[variant],
        className,
      )}
      {...props}
    >
      {Icon && <Icon className="h-3 w-3" />}
      {children}
    </button>
  );
}
