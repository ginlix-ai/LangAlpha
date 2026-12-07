/**
 * The pieces a section of the menu bar panel is drawn from: a figure still
 * loading, and a section's frame.
 */
import type { ReactNode } from 'react';

/** A value still on its way: a quiet bar where it will land, not the dash that means none. */
export function Pending({ className }: { className?: string }) {
  return (
    <span className={className} aria-hidden="true">
      <span className="mb-pending" />
    </span>
  );
}

export function Section({ title, aside, children }: { title: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="mb-section" aria-label={title}>
      <header className="mb-section-head">
        <h2 className="mb-kicker">{title}</h2>
        {aside}
      </header>
      {children}
    </section>
  );
}
