import type { TFunction } from 'i18next';
import { relativeTime } from '@/lib/format';
import { publishedBy } from '@/lib/publishedBy';
import type { KnowledgeEntry } from '@/types/knowledge';

/** "Published by Alice · 3 days ago · Version 2", the version once it was published again. */
export function publishedLine(t: TFunction, entry: KnowledgeEntry, locale: string, now: number): string {
  const by = publishedBy(
    t,
    { you: 'knowledge:byYou', named: 'knowledge:byName', unnamed: 'knowledge:byUnnamed' },
    { yours: entry.yours, name: entry.publisher_name },
    relativeTime(entry.published_at, locale, now),
  );
  return entry.seq > 1 ? `${by} · ${t('knowledge:version', { seq: entry.seq })}` : by;
}
