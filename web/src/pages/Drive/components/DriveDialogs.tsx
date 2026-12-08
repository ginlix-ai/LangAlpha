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
import { Input } from '@/components/ui/input';
import { isImeComposing } from '@/lib/ime';
import type { DriveEntry } from '@/types/drive';
import { useDriveContext } from '../driveContext';
import { isWithin, parentOf } from '../drivePaths';
import type { NameResult } from '../useDriveActions';
import { FolderPicker } from './FolderPicker';
// The page's ground, as ConfirmDialog's `surface="page"` draws it.
import '@/components/ui/confirm-dialog.css';

export const DIALOG_SURFACE = 'sm:max-w-md border dash-form';

/** What the name dialog is asked for: a new folder in `dir`, or a new name for `entry`. */
export type NameAsk = { kind: 'folder'; dir: string } | { kind: 'rename'; entry: DriveEntry };

const NAME_COPY: Record<NameAsk['kind'], { title: string; body: string; placeholder: string | null; submit: string }> = {
  rename: { title: 'drive:actions.rename', body: 'drive:rename.description', placeholder: null, submit: 'drive:actions.rename' },
  folder: { title: 'drive:actions.newFolder', body: 'drive:newFolder.description', placeholder: 'drive:newFolder.placeholder', submit: 'drive:newFolder.submit' },
};

/**
 * A name, for a new folder or a rename. On a rename the name's stem is
 * selected, so typing replaces it and keeps the extension.
 */
export function NameDialog({ ask, onClose, onSubmit }: {
  ask: NameAsk | null;
  onClose: () => void;
  /** A refusal with a `field` is shown under the field; any other has had its toast. */
  onSubmit: (name: string) => Promise<NameResult>;
}) {
  const { t } = useTranslation();
  // Keyed by the caller per ask, so the draft starts from the ask it is for.
  const [draft, setDraft] = useState(ask?.kind === 'rename' ? ask.entry.name : '');
  const [busy, setBusy] = useState(false);
  // The server's refusal of the last name sent, until the name changes.
  const [refused, setRefused] = useState<{ name: string; message: string } | null>(null);
  const trimmed = draft.trim();
  const unchanged = ask?.kind === 'rename' && trimmed === ask.entry.name;
  const valid = !!trimmed && !trimmed.includes('/') && trimmed !== '.' && trimmed !== '..';
  const submit = async () => {
    if (!valid || busy) return;
    if (unchanged) {
      onClose();
      return;
    }
    setBusy(true);
    const result = await onSubmit(trimmed);
    setBusy(false);
    if (result.ok) onClose();
    else if (result.field) setRefused({ name: trimmed, message: result.field });
  };
  const fieldError = trimmed.includes('/')
    ? t('drive:errors.slash')
    : refused?.name === trimmed
      ? refused.message
      : null;
  const copy = ask ? NAME_COPY[ask.kind] : NAME_COPY.folder;
  const title = t(copy.title);
  const description = t(copy.body);
  return (
    <Dialog open={!!ask} onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
      <DialogContent className={DIALOG_SURFACE}>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>{description}</DialogDescription>
        </DialogHeader>
        <Input
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          placeholder={copy.placeholder ? t(copy.placeholder) : undefined}
          aria-label={title}
          aria-invalid={!!fieldError || undefined}
          aria-describedby={fieldError ? 'drive-name-error' : undefined}
          autoFocus
          onFocus={(e) => {
            if (ask?.kind !== 'rename' || ask.entry.kind === 'folder') return;
            const dot = e.target.value.lastIndexOf('.');
            if (dot > 0) e.target.setSelectionRange(0, dot);
          }}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && !isImeComposing(e)) {
              e.preventDefault();
              void submit();
            }
          }}
        />
        {fieldError && (
          <p id="drive-name-error" role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>{fieldError}</p>
        )}
        <DialogFooter>
          <Button variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
          <Button onClick={() => void submit()} disabled={!valid || busy || refused?.name === trimmed}>
            {busy ? t('common.saving') : t(copy.submit)}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

/** Pick a folder to move an entry into. A folder cannot go inside itself, so it and its own folders are left out. */
export function MoveDialog({ space, entry, onClose, onMove }: {
  space: string | null;
  entry: DriveEntry | null;
  onClose: () => void;
  onMove: (entry: DriveEntry, folder: string) => Promise<NameResult>;
}) {
  const { t } = useTranslation();
  const { here } = useDriveContext();
  const [picked, setPicked] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const current = entry ? parentOf(entry.path) : '';
  const target = picked ?? current;
  const submit = async () => {
    if (!entry || target === current) return;
    setBusy(true);
    const moved = await onMove(entry, target);
    setBusy(false);
    if (moved.ok) onClose();
  };
  return (
    <Dialog open={!!entry} onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
      <DialogContent className={DIALOG_SURFACE}>
        <DialogHeader>
          <DialogTitle>{t('drive:move.title', { name: entry?.name ?? '' })}</DialogTitle>
          <DialogDescription>{t('drive:move.description')}</DialogDescription>
        </DialogHeader>
        <FolderPicker
          space={space}
          rootName={here.title}
          enabled={!!entry}
          picked={target}
          onPick={setPicked}
          here={current}
          hidden={(path) => entry?.kind === 'folder' && isWithin(path, entry.path)}
        />
        <DialogFooter>
          <Button variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
          <Button onClick={() => void submit()} disabled={busy || target === current}>
            {busy ? t('drive:move.moving') : t('drive:move.submit')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
