import { useTranslation } from 'react-i18next';
import { ListSkeleton } from '@/components/mcp/McpPrimitives';
import { formatApiErrorDetail } from '@/api/errors';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useOrgCatalogEvents } from '@/hooks/useOrgCatalog';
import { relativeTime } from '@/lib/format';
import { eventText } from './catalogText';

/** What happened to an item, newest first: each publish, rollback, audience change and maintainer change, and by whom. */
export function ItemHistory({ itemId }: { itemId: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { data, isLoading, error } = useOrgCatalogEvents(itemId);
  if (isLoading) return <ListSkeleton rows={2} />;
  if (error) return <p className="pp-note">{formatApiErrorDetail(error, t)}</p>;
  if (!data || data.length === 0) return <p className="pp-note">{t('plugins:orgCatalog.history.empty')}</p>;
  return (
    <ol className="org-history">
      {data.map((event, i) => (
        <li key={`${event.at}:${i}`} className="org-history-row">
          <span className="org-history-text">{eventText(t, event, locale)}</span>
          <time dateTime={event.at} className="org-history-when">
            {relativeTime(event.at, locale, now)}
          </time>
        </li>
      ))}
    </ol>
  );
}
