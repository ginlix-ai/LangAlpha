/**
 * Where a composer sits, on a bot's page nobody writes in (its calls, and the
 * work behind them): one line saying where to write instead, and a way there.
 */
import type { ReactNode } from 'react';

export const FOOT_ACTION = 'tap-target rounded-sm font-medium text-(--color-text-primary) underline decoration-(--color-text-quaternary) underline-offset-[3px] outline-hidden hover:decoration-(--color-text-primary) focus-visible:ring-2 focus-visible:ring-ring';

export function ReadOnlyFoot({ text, children }: { text: string; children?: ReactNode }) {
  return (
    <div
      role="note"
      data-testid="read-only-foot"
      className="flex min-h-11 w-full flex-wrap items-center justify-center gap-x-2 gap-y-1 rounded-[var(--cs-composer-stack-radius,16px)] border border-(--color-border-muted) bg-(--color-bg-card) px-4 py-2.5 text-center text-sm text-(--color-text-secondary)"
    >
      <span>{text}</span>
      {children}
    </div>
  );
}
