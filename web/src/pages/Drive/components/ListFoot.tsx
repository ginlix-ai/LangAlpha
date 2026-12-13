import { useTranslation } from 'react-i18next';
import { Trash2 } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import { integer } from '@/lib/format';
import type { DriveUsage } from '@/types/drive';
import { useDriveContext } from '../driveContext';
import { usageLine, usedBytes } from '../driveUsage';

/**
 * The foot of a space's list, the same under its files and its memos, so the
 * switch between the two moves nothing: the trash link and the space's usage.
 */
export function ListFoot({ usage }: { usage: DriveUsage | null }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { go, here } = useDriveContext();
  const line = usage ? usageLine(t, usage, locale, here.orgName) : '';
  return (
    <div className="drive-pane-foot">
      {here.allows.trashView && (
        <button type="button" className="drive-foot-link" onClick={() => go({ trash: true })}>
          <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
          {t('drive:trash.title')}
        </button>
      )}
      {usage && (
        // A narrow pane cuts the line short; its title holds all of it.
        <span
          className="drive-usage"
          title={`${line}\n${t('drive:usage.entries', { count: usage.entries, max: integer(usage.max_entries, locale) })}`}
        >
          {usage.max_bytes !== null && (
            <span className="drive-usage-bar" aria-hidden="true">
              <span style={{ width: `${Math.min(100, (usedBytes(usage) / Math.max(1, usage.max_bytes)) * 100)}%` }} />
            </span>
          )}
          <span className="drive-usage-text">{line}</span>
        </span>
      )}
    </div>
  );
}
