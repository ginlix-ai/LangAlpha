import React, { useCallback, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import { threadForkCountQuery } from '../utils/threadQueries';
import { DeleteConfirmModal } from './lazyDialogs';

export interface ThreadDeleteConfirm {
  /**
   * Ask before deleting thread `threadId`, titled `title`. `remove` runs on
   * confirm; a rejection keeps the dialog open with the error, and success
   * closes it.
   */
  requestDelete: (threadId: string, title: string, remove: () => Promise<unknown>) => void;
  /** Render once at the host's root. */
  dialog: React.ReactNode;
}

/** The one confirm every thread delete goes through (gallery card, sidebar menu). */
export function useThreadDeleteConfirm(kind: 'thread' | 'side-chat' = 'thread'): ThreadDeleteConfirm {
  const { t } = useTranslation();
  const [pending, setPending] = useState<{ threadId: string; title: string; remove: () => Promise<unknown> } | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const requestDelete = useCallback((threadId: string, title: string, remove: () => Promise<unknown>) => {
    setPending({ threadId, title, remove });
    setError(null);
  }, []);
  // Forks that borrow this thread's history stop showing it once it goes, so
  // the dialog says how many there are.
  const forkThreadId = pending?.threadId ?? '';
  const { data: forkCount } = useQuery({ ...threadForkCountQuery(forkThreadId), enabled: !!forkThreadId });
  const note = [
    kind === 'thread' && t('thread.deleteSideChatsNote'),
    forkCount && t('thread.forkCountNote', { count: forkCount }),
  ].filter(Boolean).join(' ');

  const handleConfirm = async () => {
    if (!pending || busy) return;
    setBusy(true);
    setError(null);
    try {
      await pending.remove();
      setPending(null);
    } catch (err) {
      console.error('Error deleting thread:', err);
      const detail = (err as { response?: { data?: { detail?: unknown } } })?.response?.data?.detail;
      setError(
        (typeof detail === 'string' && detail)
          || (err instanceof Error && err.message)
          || t('thread.failedDeleteThread'),
      );
    } finally {
      setBusy(false);
    }
  };

  return {
    requestDelete,
    dialog: (
      <MountOnceOpen open={!!pending}>
        <DeleteConfirmModal
          isOpen={!!pending}
          workspaceName={pending?.title ?? ''}
          onConfirm={() => void handleConfirm()}
          onCancel={() => { setPending(null); setError(null); }}
          isDeleting={busy}
          error={error}
          note={note}
          itemType="thread"
        />
      </MountOnceOpen>
    ),
  };
}
