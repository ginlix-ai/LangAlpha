import type { ReactElement } from 'react';

/**
 * The two-span `animate-ping` accent dot — an expanding, fading ring behind a
 * solid center dot — used as a "live" marker on the market-watch chip, the
 * Status panel section header, and the background-tasks tail notice.
 */
export default function PulseDot(): ReactElement {
  return (
    <span className="relative flex h-2 w-2" aria-hidden="true">
      <span
        className="animate-ping absolute inline-flex h-full w-full rounded-full opacity-75"
        style={{ background: 'var(--color-accent-primary)' }}
      />
      <span
        className="relative inline-flex h-2 w-2 rounded-full"
        style={{ background: 'var(--color-accent-primary)' }}
      />
    </span>
  );
}
