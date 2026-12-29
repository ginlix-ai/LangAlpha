import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { driveErrorType } from '@/api/drive';
import { apiErrorReason, apiErrorStatus } from '@/api/errors';
import { linkOpensQuery } from '@/api/linkOpens';
import { copySharedFile, type CopyTo, type SharedFileRef } from '@/api/sharedWithMe';
import { ToastAction } from '@/components/ui/toast';
import { toast } from '@/components/ui/use-toast';
import { invalidateDriveSpace } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { authSessionCheck } from '@/lib/authResets';
import { queryKeys } from '@/lib/queryKeys';
import { placeHref } from '@/lib/sharedLinks';
import { startWorkspace } from '@/pages/ChatAgent/utils/api';
import type { DriveUsage } from '@/types/drive';
import { nameOf } from './drivePaths';
import { driveRefusal } from './driveRefusal';
import { progressLine } from './useSaveToDrive';

export interface SharedCopyAsk extends SharedFileRef {
  to: CopyTo;
  /** The folder, Drive or workspace it goes in, as the toast names it. */
  where: string;
  /** The workspace's computer is off, and is started for the copy. */
  start?: boolean;
  /** The space's room, which a refusal is told against. */
  usage?: DriveUsage | null;
}

/**
 * Saves a copy of a file shared by link, told in toasts: one while it is
 * saved, then where it is, with a way to open it, or why it was not. The
 * server copies the published files itself; nothing passes through here.
 */
export function useSaveSharedCopy(onOpen: (route: string) => void) {
  const { t } = useTranslation();
  const locale = useLocale();
  const queryClient = useQueryClient();

  /** Whether the link itself stopped opening, which a refused copy does not
   *  say apart from a workspace that is gone. What shows it is read again too. */
  const linkGone = async (code: string): Promise<boolean> => {
    void queryClient.invalidateQueries({ queryKey: queryKeys.share.metadataOf(code) });
    void queryClient.invalidateQueries({ queryKey: queryKeys.shareLinks.withMe });
    try {
      await queryClient.fetchQuery({ ...linkOpensQuery(code), staleTime: 0 });
      return false;
    } catch (err) {
      return apiErrorStatus(err) === 404;
    }
  };

  return async ({ code, name, to, where, start = false, usage = null }: SharedCopyAsk): Promise<void> => {
    const sameAccount = authSessionCheck();
    const saving = t('drive:saveShared.saving', { name });
    const loading = toast({
      title: saving,
      description: progressLine(t(start ? 'drive:saveShared.starting' : 'drive:saveShared.copying')),
      duration: Infinity,
    });
    try {
      if (start && to.kind === 'workspace') {
        await startWorkspace(to.workspace_id);
        // Signed out meanwhile: the copy would go out as whoever is signed in now.
        if (!sameAccount()) return;
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.all });
        loading.update({ description: progressLine(t('drive:saveShared.copying')) });
      }
      const place = await copySharedFile(code, to);
      if (!sameAccount()) return;
      if (to.kind === 'drive') invalidateDriveSpace(queryClient, to.space);
      else void queryClient.invalidateQueries({ queryKey: queryKeys.workspaceFiles.workspace(to.workspace_id) });
      toast({
        title: t('drive:saveShared.saved', { name: nameOf(place.path), where }),
        action: (
          <ToastAction altText={t('drive:saveCopy.open')} onClick={() => { if (sameAccount()) onOpen(placeHref(place)); }}>
            {t('drive:saveCopy.open')}
          </ToastAction>
        ),
        duration: 8000,
      });
    } catch (err) {
      if (!sameAccount()) return;
      const failed = t('drive:saveShared.failed', { name });
      const gone = apiErrorStatus(err) === 404 && !driveErrorType(err) && await linkGone(code);
      if (!sameAccount()) return;
      if (gone) {
        toast({ variant: 'destructive', title: failed, description: t('drive:shared.gone'), duration: 6000 });
        return;
      }
      // Two files of the link a Drive takes for one: a name in the way there is saved beside, never refused.
      const clash = driveErrorType(err) === 'exists';
      const refusal = !clash && (driveErrorType(err) || to.kind === 'drive')
        ? driveRefusal(err, t, { subject: name, failed, locale, usage }).toast
        // That clash, a computer that would not start, a file too large for it: the server's own sentence says which.
        : { title: failed, description: apiErrorReason(err, t) ?? undefined };
      toast({ variant: 'destructive', ...refusal, duration: 6000 });
    } finally {
      loading.dismiss();
    }
  };
}
