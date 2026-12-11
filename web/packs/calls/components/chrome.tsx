import type { ReactNode } from 'react';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';

/**
 * A tool's bar: its name, then its own tabs or actions. Every tool draws one,
 * so the four read as one product.
 */
export function ToolHeader({ title, tabs, actions }: { title: string; tabs?: ReactNode; actions?: ReactNode }) {
  return (
    <div
      className="flex min-h-14 flex-wrap items-center gap-x-4 gap-y-2 border-b px-4 py-2 sm:px-6"
      style={{ borderColor: 'var(--color-border-muted)' }}
    >
      <div className="flex items-center gap-3">
        <SidebarReveal />
        <h1 className="title-font text-base font-semibold" style={{ color: 'var(--color-text-primary)' }}>
          {title}
        </h1>
      </div>
      {tabs ? (
        <>
          <span aria-hidden="true" className="hidden h-5 w-px sm:block" style={{ background: 'var(--color-border-muted)' }} />
          {tabs}
        </>
      ) : null}
      {actions ? <div className="ml-auto flex flex-wrap items-center gap-2">{actions}</div> : null}
    </div>
  );
}

/** Tabs inside a tool's bar. The selected one is marked by a rule under it, the nav's sanctioned edge marker. */
export function ToolTabs<T extends string>({
  value,
  onChange,
  options,
  label,
}: {
  value: T;
  onChange: (value: T) => void;
  options: readonly { value: T; label: string }[];
  label: string;
}) {
  return (
    <div role="tablist" aria-label={label} className="flex items-stretch gap-4 self-stretch">
      {options.map((option) => {
        const selected = option.value === value;
        return (
          <button
            key={option.value}
            type="button"
            role="tab"
            aria-selected={selected}
            onClick={() => onChange(option.value)}
            className="tap-target relative text-sm transition-colors"
            style={{ color: selected ? 'var(--color-text-primary)' : 'var(--color-text-tertiary)' }}
          >
            {option.label}
            {selected ? (
              <span
                aria-hidden="true"
                className="absolute inset-x-0 -bottom-2 h-0.5 rounded-full"
                style={{ background: 'var(--color-accent-primary)' }}
              />
            ) : null}
          </button>
        );
      })}
    </div>
  );
}
