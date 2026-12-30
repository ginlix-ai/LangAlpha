import { useState } from 'react';
import type { UseQueryResult } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { FolderOpen } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { PERSONAL_SPACE, spaceRef, useDriveSpaces } from '@/hooks/useDrive';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { useSharedWorkspaces } from '@/hooks/useSharedWorkspaces';
import { cn } from '@/lib/utils';
import { isHtmlFile } from '@/pages/ChatAgent/utils/filePaths';
import { isMarkdownPath } from '@/pages/Plugins/components/pluginsPage/skillPaths';
import type { Workspace } from '@/types/api';
import { DIALOG_SURFACE } from './components/DriveDialogs';
import { FolderRows } from './components/FolderPicker';
import { nameOf } from './drivePaths';
import { SPACE_GLYPHS, spaceInView, spaceName, spaceTitle } from './driveSpaces';
import { useSaveSharedCopy } from './useSaveSharedCopy';
import type { CopyTo, SharedFileRef } from '@/api/sharedWithMe';

/** Every workspace a copy may go in: the person's own, then those shared with them. */
function useWorkspacesToSaveIn() {
  const all = useAllWorkspaces();
  const own = all.data?.workspaces ?? [];
  const others = useSharedWorkspaces();
  const shared = others.data?.workspaces.map((entry) => entry.workspace) ?? [];
  const seen = new Set(own.map((ws) => ws.workspace_id));
  // Each list that was read is offered, whether or not the other was.
  const lists = [reading(all), reading(others)];
  return {
    loading: lists[0].loading,
    failed: lists.some((list) => list.failed),
    retry: () => lists.filter((list) => list.failed).forEach((list) => list.retry()),
    rows: [...own, ...shared.filter((ws) => !seen.has(ws.workspace_id))].filter((ws) => !ws.is_home),
  };
}

interface Reading {
  loading: boolean;
  failed: boolean;
  retry: () => void;
}

const reading = ({ data, isLoading, isError, refetch }: Pick<UseQueryResult, 'data' | 'isLoading' | 'isError' | 'refetch'>): Reading =>
  ({ loading: isLoading, failed: isError && !data, retry: () => void refetch() });

/** What a group of the list says in place of its rows: still reading, or that it could not. */
function GroupNote({ loading, failed, retry }: Reading) {
  const { t } = useTranslation();
  if (loading) return <p className="folder-picker-note" role="presentation">{t('common.loading')}</p>;
  if (!failed) return null;
  return (
    <p className="folder-picker-note" role="presentation">
      {t('drive:errors.loadFailed')}{' '}
      <button type="button" className="underline" onClick={retry}>{t('common.retry')}</button>
    </p>
  );
}

export interface SaveSharedCopyProps extends SharedFileRef {
  onClose: () => void;
  /** Opens the copy, by its app address. */
  onOpen: (route: string) => void;
}

/**
 * "Save a copy" of a file shared by link: one list of the person's Drives,
 * the picked one opened to its folders, and of their workspaces, the root of
 * their own Drive to begin with. Shown for as long as it is mounted; it
 * closes as the copy starts, which toasts follow from there.
 */
export default function SaveSharedCopy({ code, name, onClose, onOpen }: SaveSharedCopyProps) {
  const { t } = useTranslation();
  const save = useSaveSharedCopy(onOpen);
  const hasDrive = useFeatureEnabled('drive');
  const drives = useDriveSpaces(hasDrive);
  const { spaces = [], several } = spaceInView(t, drives.data, null);
  const { rows: workspaces, ...readingWorkspaces } = useWorkspacesToSaveIn();
  const [picked, setPicked] = useState<CopyTo | null>(null);
  const to: CopyTo | null = picked
    ?? (hasDrive ? { kind: 'drive', space: PERSONAL_SPACE, folder: '' }
      : workspaces[0] ? { kind: 'workspace', workspace_id: workspaces[0].workspace_id } : null);
  const space = to?.kind === 'drive' ? spaces.find((s) => spaceRef(s) === to.space) : undefined;
  const workspace = to?.kind === 'workspace' ? workspaces.find((ws) => ws.workspace_id === to.workspace_id) : undefined;
  const off = (ws: Workspace) => ws.status !== 'running';

  const submit = () => {
    if (!to || (!space && !workspace)) return;
    onClose();
    void save({
      code,
      name,
      to,
      where: to.kind === 'drive' && to.folder ? nameOf(to.folder) : space ? spaceTitle(t, space, several) : workspace?.name ?? '',
      start: !!workspace && off(workspace),
      usage: space?.usage,
    });
  };

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent className={DIALOG_SURFACE}>
        <DialogHeader>
          <DialogTitle>{t('drive:saveShared.title', { name })}</DialogTitle>
          <DialogDescription>
            {t(isHtmlFile(name) || isMarkdownPath(name) ? 'drive:saveShared.descriptionWithFiles' : 'drive:saveShared.description')}
          </DialogDescription>
        </DialogHeader>
        <div className="folder-picker-list" role="listbox" aria-label={t('drive:saveShared.where')}>
          {hasDrive && <p className="folder-picker-group" role="presentation">{t('drive:title')}</p>}
          <GroupNote {...reading(drives)} />
          {spaces.map((s) => {
            const ref = spaceRef(s);
            const here = to?.kind === 'drive' && to.space === ref;
            return (
              <FolderRows
                key={s.id}
                space={ref}
                rootName={spaceName(t, s)}
                rootIcon={SPACE_GLYPHS[s.kind]}
                enabled={here}
                picked={here ? to.folder : null}
                onPick={(folder) => setPicked({ kind: 'drive', space: ref, folder })}
              />
            );
          })}
          {(workspaces.length > 0 || readingWorkspaces.failed) && (
            <p className="folder-picker-group" role="presentation">{t('drive:saveShared.workspaces')}</p>
          )}
          <GroupNote {...readingWorkspaces} loading={readingWorkspaces.loading && !hasDrive} />
          {workspaces.map((ws) => {
            const here = ws === workspace;
            return (
              <button
                key={ws.workspace_id}
                type="button"
                role="option"
                aria-selected={here}
                onClick={() => setPicked({ kind: 'workspace', workspace_id: ws.workspace_id })}
                className={cn('folder-picker-row', here && 'is-picked')}
                style={{ paddingLeft: 8 }}
              >
                <FolderOpen className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-icon-muted)' }} aria-hidden="true" />
                <span className="truncate">{ws.name}</span>
              </button>
            );
          })}
        </div>
        {/* Its line is kept while it says nothing, so a pick moves no button. */}
        <p className="min-h-4 text-xs" style={{ color: 'var(--color-text-tertiary)' }} data-testid="save-shared-note">
          {workspace && off(workspace) ? t('drive:saveShared.starts')
            : space && t(`drive:place.${space.kind}`, { name: spaceName(t, space) })}
        </p>
        <DialogFooter>
          <Button variant="ghost" onClick={onClose}>{t('common.cancel')}</Button>
          <Button onClick={submit} disabled={!space && !workspace}>{t('drive:saveShared.submit')}</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
