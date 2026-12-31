import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';
import './surface.css';

/**
 * An Accounts section (Brokerages, Secrets): what the user acts on, and beside
 * it what they read once rather than scroll past under every visit to the
 * list. The side column stacks under the main one by the room the section has,
 * as a detail page's does.
 */
export function AccountsLayout({
  lead,
  aside,
  className,
  hidden,
  children,
}: {
  /** What the section is: the side column's first line, where it has one. */
  lead?: ReactNode;
  /** The side column's blocks after the lead. */
  aside: ReactNode;
  className?: string;
  hidden?: boolean;
  children: ReactNode;
}) {
  return (
    <div className={cn('accounts-page', className)} hidden={hidden}>
      <div className="accounts">
        <div className="accounts-main">{children}</div>
        <aside className="accounts-aside">
          {lead && <p className="accounts-aside-lead">{lead}</p>}
          {aside}
        </aside>
      </div>
    </div>
  );
}
