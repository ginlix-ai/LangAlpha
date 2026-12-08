import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { PERSONAL_SPACE } from '@/hooks/useDrive';
import { DIALOG_SURFACE } from './components/DriveDialogs';
import { FolderPicker } from './components/FolderPicker';
import { useSaveToDrive, type CopyAsk } from './useSaveToDrive';

export interface SaveToDriveProps extends Omit<CopyAsk, 'folder'> {
  onClose: () => void;
  /** Opens the Drive at the folder a copy landed in. */
  onOpenFolder: (folder: string) => void;
}

/**
 * "Save to Drive": pick the folder a copy of a file from outside the Drive
 * (a workspace file) is saved in, the root to begin with. Shown for as long
 * as it is mounted; it closes as the copy starts, which toasts follow from
 * there.
 */
export default function SaveToDrive({ name, read, onClose, onOpenFolder }: SaveToDriveProps) {
  const { t } = useTranslation();
  const save = useSaveToDrive(onOpenFolder);
  const [folder, setFolder] = useState('');
  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent className={DIALOG_SURFACE}>
        <DialogHeader>
          <DialogTitle>{t('drive:saveCopy.title', { name })}</DialogTitle>
          <DialogDescription>{t('drive:saveCopy.description')}</DialogDescription>
        </DialogHeader>
        <FolderPicker space={PERSONAL_SPACE} rootName={t('drive:title')} enabled picked={folder} onPick={setFolder} />
        <DialogFooter>
          <Button variant="ghost" onClick={onClose}>{t('common.cancel')}</Button>
          <Button onClick={() => { onClose(); void save({ name, read, folder }); }}>
            {t('drive:saveCopy.submit')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
