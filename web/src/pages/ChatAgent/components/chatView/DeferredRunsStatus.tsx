import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import type { DeferredRuns } from './useDeferredRuns';

/** What a view says while the runs replay left out are read, and its Retry
 *  when they could not be. */
export function DeferredRunsStatus({ runs, className = 'text-sm' }: { runs: DeferredRuns; className?: string }) {
  const { t } = useTranslation();
  if (runs.reading) {
    return <p role="status" className={cn('text-(--color-text-tertiary)', className)}>{t('common.loading')}</p>;
  }
  if (!runs.failed) return null;
  return (
    <p role="alert" className={cn('text-(--color-text-tertiary)', className)}>
      {t('chatView:chat.transcriptLoadFailed')}{' '}
      <button type="button" className="tap-target underline" onClick={runs.retry}>{t('common.retry')}</button>
    </p>
  );
}
