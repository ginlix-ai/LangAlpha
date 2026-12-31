import React from 'react';
import { useTranslation } from 'react-i18next';
import { AlertTriangle } from 'lucide-react';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogTitle,
} from '@/components/ui/dialog';
import { Button } from '@/components/ui/button';
import { CheckboxChoice } from '@/components/ui/choice';

/** A workspace's folder on a machine the user brought, which a delete leaves unless asked. */
export interface OwnMachineFolder {
  /** The folder as its owner would find it, e.g. `~/langalpha/Research`. */
  folder: string;
  /** The computer's name. */
  computer: string;
}

interface DeleteConfirmModalProps {
  isOpen: boolean;
  workspaceName: string;
  onConfirm: () => void;
  onCancel: () => void;
  isDeleting: boolean;
  error?: string | null;
  /** A line under the warning saying what else the delete changes. */
  note?: string | null;
  itemType?: 'workspace' | 'thread' | 'groupChat';
  /** Set for a workspace on the user's own machine, where its files stay unless `deleteFiles`. */
  ownMachine?: OwnMachineFolder | null;
  deleteFiles?: boolean;
  onDeleteFilesChange?: (deleteFiles: boolean) => void;
}

/** What the dialog says for each kind of thing it deletes. */
const COPY = {
  workspace: { title: 'workspace.deleteConfirm.title', ask: 'workspace.deleteConfirm.ask', cannotUndo: 'workspace.deleteConfirm.cannotUndo' },
  thread: { title: 'thread.deleteConfirm.title', ask: 'thread.deleteConfirm.ask', cannotUndo: 'thread.deleteConfirm.cannotUndo' },
  groupChat: { title: 'thread.deleteGroupChatConfirm.title', ask: 'thread.deleteGroupChatConfirm.ask', cannotUndo: 'thread.deleteGroupChatConfirm.cannotUndo' },
} as const;

/**
 * DeleteConfirmModal Component
 *
 * Confirmation dialog for deleting a workspace or thread.
 * Bottom-sheet on mobile, centered on desktop.
 */
function DeleteConfirmModal({
  isOpen,
  workspaceName,
  onConfirm,
  onCancel,
  isDeleting,
  error,
  note = null,
  itemType = 'workspace',
  ownMachine = null,
  deleteFiles = false,
  onDeleteFilesChange,
}: DeleteConfirmModalProps) {
  const { t } = useTranslation();
  const copy = COPY[itemType];
  const kept = itemType === 'workspace' ? ownMachine : null;

  return (
    <Dialog open={isOpen} onOpenChange={(open) => { if (!open) onCancel(); }}>
      <DialogContent
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-page))',
          borderColor: 'var(--color-shell-edge, var(--color-border-muted))',
        }}
      >
        {/* Warning icon + title */}
        <div data-slot="dialog-header" className="flex items-center gap-3">
          <div
            className="w-10 h-10 rounded-full flex items-center justify-center shrink-0"
            style={{ backgroundColor: 'rgba(255, 56, 60, 0.2)' }}
          >
            <AlertTriangle className="h-5 w-5" style={{ color: 'var(--color-loss)' }} />
          </div>
          <DialogTitle className="text-xl font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            {t(copy.title)}
          </DialogTitle>
        </div>

        {/* Message */}
        <DialogDescription asChild>
          <div>
            <p className="text-sm mb-2" style={{ color: 'var(--color-text-primary)' }}>
              {t(copy.ask)}
            </p>
            <p className="text-base font-medium mb-4" style={{ color: 'var(--color-text-primary)' }}>
              {t('common.quotedAsk', { name: workspaceName })}
            </p>
            {kept ? (
              <>
                <p className="text-xs mb-2" style={{ color: 'var(--color-loss)', opacity: 0.8 }}>
                  {t('workspace.deleteOwnMachine.cannotUndo', "The workspace and its threads are deleted, and this can't be undone.")}
                </p>
                <p className="text-xs break-words" style={{ color: 'var(--color-text-secondary)' }}>
                  {t(
                    'workspace.deleteOwnMachine.filesStay',
                    'Its files are in {{folder}} on {{computer}}, and they stay there.',
                    { folder: kept.folder, computer: kept.computer },
                  )}
                </p>
              </>
            ) : (
              <p className="text-xs" style={{ color: 'var(--color-loss)', opacity: 0.8 }}>
                {t(copy.cannotUndo)}
              </p>
            )}
            {note && (
              <p className="mt-2 text-xs break-words" style={{ color: 'var(--color-text-secondary)' }}>
                {note}
              </p>
            )}
          </div>
        </DialogDescription>

        {/* Outside the description, which a screen reader reads as one sentence. */}
        {kept && (
          <CheckboxChoice
            checked={deleteFiles}
            onCheckedChange={(checked) => onDeleteFilesChange?.(checked)}
            disabled={isDeleting}
            className="items-start gap-2 rounded-md text-xs"
            markClassName="mt-0.5"
            style={{ color: 'var(--color-text-primary)' }}
          >
            <span className="min-w-0 break-words">
              {t('workspace.deleteOwnMachine.alsoDeleteFiles', 'Also delete {{folder}} from this machine', { folder: kept.folder })}
            </span>
          </CheckboxChoice>
        )}

        <DialogFooter message={error}>
          <Button variant="ghost" onClick={onCancel} disabled={isDeleting}>
            {t('common.cancel')}
          </Button>
          <Button variant="destructive" onClick={onConfirm} disabled={isDeleting}>
            {isDeleting ? t('common.deleting') : t('common.delete')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

export default DeleteConfirmModal;
