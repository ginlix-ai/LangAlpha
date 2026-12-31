import React, { useState, useEffect, useId } from 'react';
import { useTranslation } from 'react-i18next';
import { Edit2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogTitle,
} from '@/components/ui/dialog';

interface RenameThreadModalProps {
  isOpen: boolean;
  currentTitle: string;
  onConfirm: (newTitle: string) => void;
  onCancel: () => void;
  isRenaming: boolean;
  error?: string | null;
  /** The dialog's title, where it renames something other than a thread. */
  heading?: string;
}

/**
 * RenameThreadModal Component
 *
 * Modal for renaming a thread.
 * Bottom-sheet on mobile, centered on desktop.
 */
function RenameThreadModal({ isOpen, currentTitle, onConfirm, onCancel, isRenaming, error, heading }: RenameThreadModalProps) {
  const { t } = useTranslation();
  const titleInputId = useId();
  const [newTitle, setNewTitle] = useState('');

  // Reset form when modal opens/closes or currentTitle changes
  useEffect(() => {
    if (isOpen) {
      setNewTitle(currentTitle || '');
    } else {
      setNewTitle('');
    }
  }, [isOpen, currentTitle]);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (newTitle.trim() && !isRenaming) {
      onConfirm(newTitle.trim());
    }
  };

  return (
    <Dialog open={isOpen} onOpenChange={(open) => { if (!open) onCancel(); }}>
      <DialogContent
        aria-describedby={undefined}
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-page))',
          borderColor: 'var(--color-shell-edge, var(--color-border-muted))',
        }}
      >
        {/* Header */}
        <div className="flex items-center gap-3">
          <div
            className="w-10 h-10 rounded-full flex items-center justify-center shrink-0"
            style={{ backgroundColor: 'var(--color-graphite-soft)' }}
          >
            <Edit2 className="h-5 w-5" style={{ color: 'var(--color-graphite)' }} />
          </div>
          <DialogTitle className="text-xl font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            {heading ?? t('thread.renameThread')}
          </DialogTitle>
        </div>

        {/* Form */}
        <form onSubmit={handleSubmit}>
          <div className="mb-4">
            <label htmlFor={titleInputId} className="block text-sm font-medium mb-2" style={{ color: 'var(--color-text-primary)' }}>
              {t('nav.threadTitle')}
            </label>
            <Input
              id={titleInputId}
              type="text"
              value={newTitle}
              onChange={(e) => setNewTitle(e.target.value)}
              placeholder={t('thread.titlePlaceholder')}
              maxLength={255}
              disabled={isRenaming}
              className="w-full"
              style={{
                backgroundColor: 'var(--color-shell-fill, var(--color-border-muted))',
                border: '1px solid var(--color-shell-edge, var(--color-border-muted))',
                color: 'var(--color-text-primary)',
              }}
              autoFocus
            />
            <p className="text-xs mt-1" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('thread.titleLength', { length: newTitle.length, max: 255 })}
            </p>
          </div>

          <DialogFooter message={error}>
            <Button type="button" variant="ghost" onClick={onCancel} disabled={isRenaming}>
              {t('common.cancel')}
            </Button>
            <Button type="submit" disabled={isRenaming || !newTitle.trim() || newTitle.trim() === currentTitle}>
              {isRenaming ? t('thread.renaming') : t('nav.renameThread')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

export default RenameThreadModal;
