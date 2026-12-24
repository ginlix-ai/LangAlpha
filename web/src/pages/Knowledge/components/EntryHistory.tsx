import type React from 'react';
import { useTranslation } from 'react-i18next';
import { ListError, ListSkeleton, TagBadge } from '@/components/mcp/McpPrimitives';
import { useKnowledgeHistory } from '@/hooks/useKnowledge';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { formatTimestamp, relativeTime } from '@/lib/format';
import { publishedBy } from '@/lib/publishedBy';
import { cn } from '@/lib/utils';
import type { KnowledgeEntry, KnowledgePublication, KnowledgePublishedFile } from '@/types/knowledge';

/** A file of a publish still in the knowledge base, which a version can open. */
type PlacedFile = KnowledgePublishedFile & { path: string };
const placed = (f: KnowledgePublishedFile): f is PlacedFile => f.path !== null;

const BY = { you: 'knowledge:history.byYou', named: 'knowledge:history.byName', unnamed: 'knowledge:history.byUnnamed' };

/**
 * An entry's publications, newest first: who published each version, when,
 * and the note they left. A version's files open as they stood then; the
 * newest opens the file as it is now.
 */
export function EntryHistory({ space, entry, shown, onOpen }: {
  space: string;
  entry: KnowledgeEntry;
  /** The file and version in view, marked in the list; null version is the latest. */
  shown: { path: string | null; version: number | null };
  /** Opens a file of the entry at a version; null is its latest. */
  onOpen: (path: string, version: number | null) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const history = useKnowledgeHistory(space, entry.root_entry_id);
  const by = (p: KnowledgePublication) =>
    publishedBy(t, BY, { yours: p.yours, name: p.publisher_name }, relativeTime(p.published_at, locale, now));
  const inEntry = (f: PlacedFile) => f.path.slice(entry.path.length + 1) || f.path;
  let body: React.ReactNode;
  if (history.error && !history.data) body = <ListError onRetry={() => void history.refetch()}>{t('knowledge:history.loadFailed')}</ListError>;
  else if (!history.data) body = <ListSkeleton rows={2} />;
  else {
    const latest = history.data[0];
    // A file's latest version is the head, shown without a version in the address.
    const versionOf = (f: PlacedFile) => (latest?.files.some((l) => l.path === f.path && l.seq === f.seq) ? null : f.seq);
    body = (
      <ol className="flex flex-col gap-2.5">
        {history.data.map((p) => {
          const files = p.files.filter(placed);
          const single = entry.kind === 'file' && files.length === 1 ? files[0] : null;
          const isShown = !!single && shown.path === single.path && shown.version === versionOf(single);
          return (
            <li key={p.publication_id} className="flex flex-col gap-0.5 text-sm">
              <div className="flex items-center gap-2">
                {single ? (
                  <button
                    type="button"
                    className={cn('font-medium hover:underline underline-offset-2', isShown && 'underline')}
                    aria-current={isShown || undefined}
                    onClick={() => onOpen(single.path, versionOf(single))}
                  >
                    {t('knowledge:history.version', { seq: p.seq })}
                  </button>
                ) : (
                  <span className="font-medium">{t('knowledge:history.version', { seq: p.seq })}</span>
                )}
                {p === latest && <TagBadge soft>{t('knowledge:history.current')}</TagBadge>}
              </div>
              <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }} title={formatTimestamp(p.published_at, locale)}>{by(p)}</span>
              {p.note && <span style={{ color: 'var(--color-text-secondary)' }}>{p.note}</span>}
              {!single && files.length > 0 && (
                <ul className="mt-0.5 flex flex-col gap-0.5 text-xs">
                  {files.map((f) => (
                    <li key={f.entry_id} className="flex items-baseline gap-1.5">
                      {/* A file a later publish dropped is kept for the record but no longer opens. */}
                      {f.live ? (
                        <button type="button" className="drive-link-button" onClick={() => onOpen(f.path, versionOf(f))}>{inEntry(f)}</button>
                      ) : (
                        <span>{inEntry(f)}</span>
                      )}
                      <span style={{ color: 'var(--color-text-tertiary)' }}>
                        {t('knowledge:history.fileVersion', { seq: f.seq })}
                        {!f.live && ` · ${t('knowledge:history.removed')}`}
                      </span>
                    </li>
                  ))}
                </ul>
              )}
            </li>
          );
        })}
      </ol>
    );
  }
  return (
    <section className="knowledge-history" aria-label={t('knowledge:history.title')}>
      <h2 className="mb-2 text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>{t('knowledge:history.title')}</h2>
      {body}
    </section>
  );
}
