import { useTranslation } from 'react-i18next';
import type { ProgressRenderProps } from '@/packs/slots/chat';

/**
 * A job that fetches the reading list's pages reports each host it reached
 * under `data.hosts`, one line per update to its progress file:
 *
 *   echo '{"kind": "example.fetch_pages", "message": "a.example", "data": {"hosts": ["a.example"]}}' \
 *     >> "$LANGALPHA_PROGRESS_FILE"
 *
 * The kind's name takes what the server's does (lower case, digits and `_`),
 * or the server drops the line. Its slot reads as how many it fetched and the
 * last one, each a text node: the hosts come from the job's own code.
 */
export function FetchProgress({ data, stale }: ProgressRenderProps) {
  const { t } = useTranslation();
  const hosts = Array.isArray(data?.hosts) ? data.hosts.filter((host): host is string => typeof host === 'string') : [];
  const last = hosts.at(-1);
  return (
    <span
      data-example-progress=""
      className={stale ? 'flex min-w-0 gap-1 text-(--color-text-tertiary)' : 'flex min-w-0 gap-1'}
    >
      <span className="shrink-0 tabular-nums">{t('readingList.fetched', { count: hosts.length })}</span>
      {last && <span className="min-w-0 truncate">{last}</span>}
    </span>
  );
}
