import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { apiErrorObject } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';

interface Warning {
  spaces: { name: string; writable: boolean }[];
  confirmation: string;
}

/** Retry the exact change that raised the warning, including the selected modes. */
export function useDriveWarning(disabled = false, draftKey = '') {
  const { t } = useTranslation();
  const [pending, setPending] = useState<{ draftKey: string; warning: Warning; retry: (key: string) => void } | null>(null);
  const warn = (err: unknown, retry: (key: string) => void) => {
    const detail = apiErrorObject(err);
    if (detail?.type !== 'drive_warning') return false;
    setPending({ draftKey, warning: detail as unknown as Warning, retry });
    return true;
  };
  // A refresh can change the audience or available Drives while the server
  // checks the request. A confirmation belongs only to that exact draft.
  if (pending && pending.draftKey !== draftKey) setPending(null);
  const warning = pending && (
    <Dialog open onOpenChange={(open) => { if (!open) setPending(null); }}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{t('sharedWorkspace.drive.warningTitle')}</DialogTitle>
          <DialogDescription>{t('sharedWorkspace.drive.warningBody')}</DialogDescription>
        </DialogHeader>
        <ul className="max-h-56 space-y-2 overflow-y-auto text-sm">
          {pending.warning.spaces.map((s, i) => (
            <li key={i} className="flex items-center justify-between gap-2">
              <span className="wrap-anywhere font-medium">{s.name}</span>
              <span className="shrink-0">{t(s.writable ? 'sharedWorkspace.drive.write' : 'sharedWorkspace.drive.read')}</span>
            </li>
          ))}
        </ul>
        <DialogFooter>
          <Button type="button" variant="ghost" onClick={() => setPending(null)}>{t('common.cancel')}</Button>
          <Button type="button" disabled={disabled} onClick={() => {
            setPending(null);
            pending.retry(pending.warning.confirmation);
          }}>{t('sharedWorkspace.drive.accept')}</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
  return { warn, warning };
}
