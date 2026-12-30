import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Loader } from '@/components/ui/loader';
import { ToastAction } from '@/components/ui/toast';
import { toast } from '@/components/ui/use-toast';
import { invalidateDriveSpace, PERSONAL_SPACE, useDriveSpaces } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { authSessionCheck, registerAuthReset } from '@/lib/authResets';
import { formatBytes } from '@/lib/format';
import { copyIntoDrive } from './copyIntoDrive';
import { nameOf, parentOf } from './drivePaths';
import { driveRefusal } from './driveRefusal';
import { refusedUpFront } from './useDriveUpload';

export interface CopyAsk {
  /** The file's name, which the copy keeps unless the folder has a file by it. */
  name: string;
  /** The file's bytes, as a download gives them. */
  read: () => Promise<ArrayBuffer>;
  /** The Drive folder it goes in; '' is the root. */
  folder: string;
}

/** The copies still going, each stopped when the account changes. */
const copies = new Set<AbortController>();

// A copy reads one account's file and then saves it: left running past a
// sign-out or an account switch, its save would go out as the next account.
registerAuthReset(() => {
  for (const ctrl of copies) ctrl.abort();
  copies.clear();
});

/** A toast's second line while something runs. */
export function progressLine(text: string) {
  return (
    <span className="inline-flex items-center gap-2 text-xs">
      <span aria-hidden="true" className="shrink-0">
        <Loader size={14} className="text-current" />
      </span>
      {text}
    </span>
  );
}

/**
 * Copies a file from outside the Drive into the person's own space, once,
 * told in toasts: one that follows the read and the upload, then where the
 * copy landed, with a way to open that folder, or why it did not. The bytes
 * go as an upload dropped on that folder would, so a large file goes in
 * parts and the space's limits refuse it in the Drive's own words, but never
 * over a file already there (`copyIntoDrive`).
 */
export function useSaveToDrive(onOpenFolder: (folder: string) => void) {
  const { t } = useTranslation();
  const locale = useLocale();
  const queryClient = useQueryClient();
  const { data: spaces } = useDriveSpaces();
  const usage = spaces?.find((s) => s.kind === 'personal')?.usage ?? null;

  return async ({ name, read, folder }: CopyAsk): Promise<void> => {
    const loading = toast({
      title: t('drive:saveCopy.saving', { name }),
      description: progressLine(t('drive:saveCopy.reading')),
      duration: Infinity,
    });
    let size: number | null = null;
    const sameAccount = authSessionCheck();
    const ctrl = new AbortController();
    copies.add(ctrl);
    try {
      const file = new File([await read()], name);
      ctrl.signal.throwIfAborted();
      size = file.size;
      const refused = refusedUpFront([size], usage)[0];
      if (refused) throw refused.error;
      const total = formatBytes(size, locale);
      const path = await copyIntoDrive(PERSONAL_SPACE, folder, file, {
        onProgress: (loaded) => loading.update({
          description: progressLine(t('drive:upload.progress', { loaded: formatBytes(loaded, locale), total })),
        }),
        onVerifying: () => loading.update({ description: progressLine(t('drive:upload.verifying')) }),
      }, ctrl.signal);
      copies.delete(ctrl);
      loading.dismiss();
      invalidateDriveSpace(queryClient, PERSONAL_SPACE);
      const dir = parentOf(path);
      toast({
        title: t('drive:saveCopy.saved', { name: nameOf(path), folder: dir ? nameOf(dir) : t('drive:title') }),
        action: (
          <ToastAction altText={t('drive:saveCopy.open')} onClick={() => onOpenFolder(dir)}>
            {t('drive:saveCopy.open')}
          </ToastAction>
        ),
        duration: 8000,
      });
    } catch (err) {
      copies.delete(ctrl);
      loading.dismiss();
      // The last account's copy, stopped: nothing of it is the next one's to read.
      if (!sameAccount()) return;
      const failed = t('drive:saveCopy.failed', { name });
      toast({
        variant: 'destructive',
        ...driveRefusal(err, t, { subject: name, failed, locale, usage, size }).toast,
        duration: 6000,
      });
    }
  };
}
