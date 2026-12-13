import { useRef, useState } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { ArrowLeft, HardDriveDownload, History, RefreshCw } from 'lucide-react';
import { HeaderButton } from '@/components/mcp/McpPrimitives';
import { Button } from '@/components/ui/button';
import { knowledgeHref } from '@/components/knowledge/knowledgeLinks';
import { useLocale } from '@/hooks/useLocale';
import { useNarrowContainer } from '@/hooks/useNarrowContainer';
import { useNow } from '@/hooks/useNow';
import { driveHref, fillLocation, type DriveLocation, type ReadLocation } from '@/lib/driveLinks';
import { DriveBar } from '@/pages/Drive/components/DriveBar';
import { PaneAction } from '@/pages/Drive/components/PaneFrame';
import { DriveView } from '@/pages/Drive/DriveView';
import { isWithinKey } from '@/pages/Drive/drivePaths';
import type { KnowledgeEntry } from '@/types/knowledge';
import { EntryGlyphTile } from './EntryGlyphTile';
import { EntryHistory } from './EntryHistory';
import { EntryMenu } from './EntryMenu';
import { publishedLine } from './entryWords';
import { canUpdate, useEntryAsks } from './useEntryAsks';

/** Past this width a folder entry shows its list and the open file side by side, as the Drive does. */
const SPLIT_WIDTH = 760;

/**
 * One entry, read only: its title, who published which version when, and
 * what can be done (its history, a copy into the person's Drive, and for its
 * publisher or a manager an update and an unpublish), over the Drive's own
 * view of its file or folder. Moving about stays inside the entry; a move
 * out of it (the folder above, a closed file) comes back to the list, and
 * the trash (its managers') opens in the Drive.
 */
export function EntryView({ space, entry, at, onBack }: {
  /** The knowledge base's id. */
  space: string;
  entry: KnowledgeEntry;
  /** The place inside the entry the address names, as the Drive reads one; empty is the entry itself. */
  at: ReadLocation;
  onBack: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const navigate = useNavigate();
  const asks = useEntryAsks(space, onBack);
  const [historyOpen, setHistoryOpen] = useState(false);
  const boxRef = useRef<HTMLDivElement>(null);
  const narrow = useNarrowContainer(boxRef, SPLIT_WIDTH);
  const folder = entry.kind === 'folder';

  // The entry itself until the address names a place in it; a place outside it (a stale or edited link) is the entry too.
  const inEntry = (path: string | null | undefined) => !path || isWithinKey(path, entry.path);
  const named = !!(at.file || at.dir) && inEntry(at.file) && inEntry(at.dir);
  const loc: ReadLocation = named ? { ...at, space } : fillLocation(folder ? { space, dir: entry.path } : { space, file: entry.path });
  const go = (to: DriveLocation, { replace = false }: { replace?: boolean } = {}) => {
    // An explicit null is the person's own Drive; only a space left out stays in this one.
    if (to.trash || (to.space !== undefined && to.space !== space)) {
      navigate(driveHref(to.trash ? { ...to, space } : to));
      return;
    }
    if (!isWithinKey(to.file ?? to.dir ?? '', entry.path)) {
      onBack();
      return;
    }
    navigate(knowledgeHref({ space, entry: entry.root_entry_id, at: to }), { replace });
  };

  return (
    <div className="knowledge-entry">
      <header className="knowledge-entry-head">
        <div className="flex min-w-0 items-center gap-2.5">
          <Button type="button" variant="ghost" size="icon" className="tap-target h-7 w-7 shrink-0" onClick={onBack} aria-label={t('knowledge:entry.back')}>
            <ArrowLeft className="h-4 w-4" aria-hidden="true" />
          </Button>
          <EntryGlyphTile entry={entry} />
          <div className="min-w-0 flex-1">
            <h1 className="truncate text-base font-semibold leading-6" title={entry.title}>{entry.title}</h1>
            <p className="truncate text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{publishedLine(t, entry, locale, now)}</p>
          </div>
          <div className="flex shrink-0 items-center gap-1.5">
            <PaneAction
              variant="ghost"
              icon={History}
              label={t('knowledge:entry.history')}
              compact={!!narrow}
              onClick={() => setHistoryOpen((o) => !o)}
              aria-expanded={historyOpen}
            />
            <PaneAction icon={HardDriveDownload} label={t('knowledge:entry.saveToDrive')} compact={!!narrow} onClick={() => asks.save(entry)} />
            <EntryMenu entry={entry} asks={asks} withSave={false} />
          </div>
        </div>
        {entry.summary && <p className="max-w-[72ch] text-sm" style={{ color: 'var(--color-text-secondary)' }}>{entry.summary}</p>}
        {entry.source_changed && canUpdate(entry) && (
          <DriveBar
            role="status"
            actions={(
              <HeaderButton variant="primary" icon={RefreshCw} onClick={() => asks.update(entry)}>
                {t('knowledge:entry.publishUpdate')}
              </HeaderButton>
            )}
          >
            {t('knowledge:entry.sourceChanged', { seq: entry.seq })}
          </DriveBar>
        )}
      </header>
      {historyOpen && (
        <EntryHistory
          space={space}
          entry={entry}
          shown={{ path: loc.file, version: loc.version }}
          onOpen={(path, version) => go({ file: path, version })}
        />
      )}
      <div className="knowledge-entry-body" ref={boxRef}>
        {narrow !== null && (
          <DriveView
            loc={loc}
            navigate={go}
            host="panel"
            // A file entry is the file alone; a folder's list sits beside its open file where there is room.
            single={!folder || narrow}
            within={{ path: entry.path, name: entry.title }}
          />
        )}
      </div>
      {asks.dialogs}
    </div>
  );
}
