/**
 * Renaming, archiving and deleting a workspace's threads or group chats, by
 * the rules a shared thread's follow: anyone in the workspace renames and
 * archives one, and its starter or a manager deletes it. One set of dialogs
 * for the host to render.
 */
import { useCallback, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { apiErrorReason } from '@/api/errors';
import { useSharedEntry } from '@/hooks/useSharedWorkspaces';
import { useUser } from '@/hooks/useUser';
import { queryKeys } from '@/lib/queryKeys';
import { threadStanding } from '@/lib/sharedThreads';
import { patchThreadTitle } from '@/lib/threadListCache';
import type { Thread } from '@/types/api';
import { deleteThreadRow } from '../hooks/deleteThreadRow';
import { setThreadArchived } from '../hooks/threadRowMutations';
import { updateThreadTitle } from '../utils/api';
import RenameThreadModal from './RenameThreadModal';
import { useArchiveThreadConfirm } from './threadArchiveAction';
import { useThreadDeleteConfirm } from './threadDeleteAction';

type Row = Pick<Thread, 'thread_id' | 'title' | 'shared'>;

export function useThreadRowActions(workspaceId: string, { kind = 'thread', onGone }: {
  kind?: 'thread' | 'groupChat';
  /** The row left this list: archived or deleted from here. */
  onGone?: (threadId: string, how: 'archived' | 'deleted') => void;
} = {}) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const sharedEntry = useSharedEntry(workspaceId);
  const { user } = useUser();
  const me = sharedEntry ? user?.user_id : undefined;
  const canManage = !!sharedEntry?.shared.can_manage;
  const { requestDelete, dialog: deleteDialog } = useThreadDeleteConfirm(kind);
  const { requestArchive, dialog: archiveDialog } = useArchiveThreadConfirm();
  const [renaming, setRenaming] = useState<Row | null>(null);
  const [renameBusy, setRenameBusy] = useState(false);
  const [renameError, setRenameError] = useState<string | null>(null);

  const titleOf = useCallback(
    (row: Row) => row.title || t(kind === 'groupChat' ? 'bots:groupChat.untitled' : 'nav.untitledThread'),
    [t, kind],
  );

  const rename = useCallback((row: Row) => {
    setRenaming(row);
    setRenameError(null);
  }, []);
  const confirmRename = async (title: string) => {
    if (!renaming) return;
    if (!renaming.thread_id) {
      setRenameError(t('thread.invalidThread'));
      return;
    }
    setRenameBusy(true);
    setRenameError(null);
    try {
      const saved = await updateThreadTitle(renaming.thread_id, title) as Partial<Thread>;
      // The writer the lifecycle feed uses for generated titles; `updated_at`
      // versions it, so a slower generated title cannot undo this one.
      patchThreadTitle(queryClient, renaming.thread_id, saved.title ?? title, saved.updated_at);
      void queryClient.invalidateQueries({ queryKey: queryKeys.threads.byWorkspace(workspaceId) });
      setRenaming(null);
    } catch (err) {
      setRenameError(apiErrorReason(err, t) ?? t('thread.failedRenameThread'));
    } finally {
      setRenameBusy(false);
    }
  };

  // Archiving asks first while a run is live; unarchiving never does. Either
  // is optimistic, so the row's exit is the feedback, and a failure puts it back.
  const archive = useCallback((row: Row) => {
    if (!row.thread_id) return;
    requestArchive(row.thread_id, () => {
      void setThreadArchived(queryClient, workspaceId, row.thread_id, true).then((ok) => {
        if (ok) onGone?.(row.thread_id, 'archived');
      });
    });
  }, [requestArchive, queryClient, workspaceId, onGone]);

  const unarchive = useCallback(async (row: Row) => {
    if (!row.thread_id) return;
    await setThreadArchived(queryClient, workspaceId, row.thread_id, false);
  }, [queryClient, workspaceId]);

  const remove = useCallback((row: Row) => {
    if (!row.thread_id) return;
    requestDelete(row.thread_id, titleOf(row), async () => {
      await deleteThreadRow(queryClient, workspaceId, row.thread_id);
      onGone?.(row.thread_id, 'deleted');
    });
  }, [requestDelete, titleOf, queryClient, workspaceId, onGone]);

  const canDelete = useCallback((row: Row) => threadStanding(row.shared, me, canManage).canDelete, [me, canManage]);

  const dialogs = (
    <>
      {deleteDialog}
      {archiveDialog}
      <RenameThreadModal
        isOpen={!!renaming}
        currentTitle={renaming?.title || ''}
        heading={kind === 'groupChat' ? t('bots:groupChat.rename') : undefined}
        onConfirm={(title) => void confirmRename(title)}
        onCancel={() => { setRenaming(null); setRenameError(null); }}
        isRenaming={renameBusy}
        error={renameError}
      />
    </>
  );

  return { rename, archive, unarchive, remove, canDelete, dialogs };
}
