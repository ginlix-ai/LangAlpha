import type { ReactNode } from 'react';
import type { HistoryWindowSnapshot } from '../../session/history/historyWindow';
import { OlderHistorySkeleton } from './OlderHistorySkeleton';

/**
 * Sits a side pane's transcript at the bottom of its scroller while it opened
 * mid-way (historyWindow `aligned`), as ChatView does its own: a few short
 * turns at the top would each be pushed down by the older pages landing above
 * them, with no scroll room to take that back.
 */
export function HistoryFloor({ history, children }: { history: HistoryWindowSnapshot; children: ReactNode }) {
  const { aligned, status } = history;
  return (
    <div className={aligned ? 'flex min-h-full flex-col justify-end' : undefined}>
      {aligned && (status === 'idle' || status === 'loading') && <OlderHistorySkeleton />}
      {children}
    </div>
  );
}
