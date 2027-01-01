import type React from 'react';

/** A list group's sticky header: its name, a rule, and how many rows it holds. */
export function GroupHeader({ label, count }: { label: string; count: number }): React.ReactElement {
  return (
    <div
      className="flex items-baseline gap-2 px-3 mb-0.5 sticky top-0 z-10 py-1 -mx-1"
      style={{ backgroundColor: 'var(--color-bg-card)' }}
    >
      <span
        className="text-[0.5938rem] font-semibold uppercase tracking-[0.16em]"
        style={{ color: 'var(--color-text-tertiary)' }}
      >
        {label}
      </span>
      <span
        className="flex-1 h-px"
        style={{ backgroundColor: 'var(--color-border-muted)' }}
      />
      <span
        className="text-[0.625rem] dashboard-mono tabular-nums"
        style={{ color: 'var(--color-text-tertiary)', opacity: 0.7 }}
      >
        {String(count).padStart(2, '0')}
      </span>
    </div>
  );
}
