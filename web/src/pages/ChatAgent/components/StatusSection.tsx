import type { ReactElement, ReactNode } from 'react';
import PulseDot from '@/components/ui/pulse-dot';
import type { StatusSectionId } from './chatView/threadStatus';

const TERTIARY = { color: 'var(--color-text-tertiary)' as const };

/** A titled panel section, which a tray chip can bring to the top by its
 *  id. The pulse marks a section with something live in it. */
export function StatusSection({
  id,
  title,
  caption,
  live = true,
  children,
}: {
  id: StatusSectionId;
  title: string;
  caption?: string;
  live?: boolean;
  children: ReactNode;
}): ReactElement {
  return (
    <section className="mb-5 scroll-mt-4" data-status-section={id}>
      <div className="mb-2 flex items-center gap-2">
        {live && <PulseDot />}
        <span className="text-xs font-semibold uppercase tracking-wide" style={TERTIARY}>
          {title}
        </span>
        {caption && (
          <span className="ml-auto text-[0.6875rem]" style={TERTIARY}>
            {caption}
          </span>
        )}
      </div>
      {children}
    </section>
  );
}
