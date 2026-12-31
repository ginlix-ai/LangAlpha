import { useTranslation } from 'react-i18next';
import { MetaText, ServerNameLine, ServerRowShell, TagBadge } from '@/components/mcp/McpPrimitives';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import type { KnowledgeEntry } from '@/types/knowledge';
import { EntryGlyphTile, entryShape, type EntryShape } from './EntryGlyphTile';
import { EntryMenu } from './EntryMenu';
import { publishedLine } from './entryWords';
import type { EntryAsks } from './useEntryAsks';

const SHAPE_LABEL = {
  file: 'knowledge:kinds.file',
  folder: 'knowledge:kinds.folder',
  memo: 'knowledge:kinds.memo',
  thread: 'knowledge:kinds.thread',
} as const satisfies Record<EntryShape, string>;

/** One entry in a knowledge base's list: what it is, its title and summary, who published it when, and its menu. */
export function EntryRow({ entry, onOpen, asks }: { entry: KnowledgeEntry; onOpen: () => void; asks: EntryAsks }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const shape = entryShape(entry);
  const label = t(SHAPE_LABEL[shape]);
  return (
    <ServerRowShell
      testid={`knowledge-entry-${entry.root_entry_id}`}
      tile={<EntryGlyphTile entry={entry} />}
      onOpen={onOpen}
      main={(
        <>
          <ServerNameLine name={entry.title} onOpen={onOpen}>
            {/* A file's and a folder's icon says it already. */}
            {shape === 'file' || shape === 'folder' ? <span className="sr-only">{label}</span> : <TagBadge soft>{label}</TagBadge>}
            {entry.source_changed && <TagBadge soft>{t('knowledge:entry.changedTag')}</TagBadge>}
          </ServerNameLine>
          {entry.summary && (
            <p className="text-xs line-clamp-2" style={{ color: 'var(--color-text-secondary)' }}>{entry.summary}</p>
          )}
          <MetaText>{publishedLine(t, entry, locale, now)}</MetaText>
        </>
      )}
      actions={<EntryMenu entry={entry} asks={asks} />}
    />
  );
}
