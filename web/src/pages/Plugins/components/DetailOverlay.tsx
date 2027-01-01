import React from 'react';
import { ModalShell } from '@/components/ui/ModalShell';

/**
 * A detail as a dialog (an order): the house dialog shell at its wide size,
 * with the header pinned over a hairline and the body scrolling. The panel
 * follows its content, so a short detail is a short card and a long one
 * fills the viewport and scrolls inside. Exit animations need an
 * `AnimatePresence` around the call site's conditional render. The Plugins
 * page shows its details as pages instead (`DetailPage`).
 */
export function DetailOverlay({
  labelId,
  onClose,
  header,
  footer,
  anchor,
  density = 'reading',
  children,
}: {
  labelId: string;
  onClose: () => void;
  header: React.ReactNode;
  /** Pinned action bar under the scroll body (lifecycle buttons, confirms). */
  footer?: React.ReactNode;
  anchor?: React.ComponentProps<typeof ModalShell>['anchor'];
  /** `page` while the detail shows a document in place of its fields. */
  density?: 'reading' | 'page';
  children: React.ReactNode;
}) {
  return (
    <ModalShell
      labelId={labelId}
      onClose={onClose}
      width="wide"
      anchor={anchor}
      header={header}
      footer={footer || undefined}
      density={density}
    >
      {children}
    </ModalShell>
  );
}

/** One label/value line in a config section. Values render in mono — they
 *  are commands, URLs and var names, not prose. */
export function DetailField({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div className="flex items-baseline gap-3 text-[0.8125rem]">
      <span
        className="w-24 shrink-0"
        style={{ color: 'var(--color-text-tertiary)' }}
      >
        {label}
      </span>
      <span
        className="min-w-0 break-all"
        style={{
          color: 'var(--color-text-secondary)',
          fontFamily: "'JetBrains Mono', 'Menlo', monospace",
          fontSize: '0.75rem',
        }}
      >
        {children}
      </span>
    </div>
  );
}
