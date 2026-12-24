import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import { isPlatformMode } from '@/config/hostMode';
import { useDriveContext, type DriveListView } from '../driveContext';

/**
 * The switch between the Drive's views at the top of the page: its files
 * folder by folder, its memos wherever they sit, and in the person's own
 * Drive the files others shared with them, where there are others. The
 * current one carries the memo tabs' neutral underline. `compact` shortens
 * the last one, which leaves room for the list's actions beside it.
 */
export function DriveViews({ current, compact }: { current: DriveListView; compact: boolean }) {
  const { t } = useTranslation();
  const { showView, here } = useDriveContext();
  const views: { key: DriveListView; label: string; short?: string }[] = [
    { key: 'files', label: t('drive:views.files') },
    { key: 'memos', label: t('drive:memos.title') },
    ...(isPlatformMode && here.space?.kind === 'personal' ? [{ key: 'shared' as const, label: t('drive:shared.title'), short: t('drive:shared.short') }] : []),
  ];
  return (
    <nav className="drive-views" aria-label={t('drive:views.label')}>
      {views.map((v) => (
        <button
          key={v.key}
          type="button"
          className={cn('drive-tab', current === v.key && 'is-active')}
          aria-label={v.label}
          aria-current={current === v.key ? 'page' : undefined}
          onClick={() => {
            if (current !== v.key) showView(v.key);
          }}
        >
          {(compact && v.short) || v.label}
        </button>
      ))}
    </nav>
  );
}
