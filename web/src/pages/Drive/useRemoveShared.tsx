import { useTranslation } from 'react-i18next';
import type { SharedFileRef } from '@/api/sharedWithMe';
import { ToastAction } from '@/components/ui/toast';
import { toast } from '@/components/ui/use-toast';
import { useSharedWithMeChanges } from '@/hooks/useSharedWithMe';

/** Takes a file off the list of those shared with the person, with a way back: nothing else here leads to it again. */
export function useRemoveShared() {
  const { t } = useTranslation();
  const { opened, removed } = useSharedWithMeChanges();
  const failed = () => toast({ variant: 'destructive', title: t('drive:shared.removeFailed') });
  return ({ code, name }: SharedFileRef) =>
    void removed(code).then(
      () => toast({
        title: t('drive:shared.removed', { name }),
        action: (
          <ToastAction altText={t('drive:shared.undo')} onClick={() => void opened(code).catch(failed)}>
            {t('drive:shared.undo')}
          </ToastAction>
        ),
      }),
      failed,
    );
}
