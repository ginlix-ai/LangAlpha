import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowLeft, ChevronRight } from 'lucide-react';
import { ListError } from '@/components/mcp/McpPrimitives';
import { RowsSkeleton } from './RowsSkeleton';
import { spaceRef, useDriveList } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import type { DriveEntry, DriveSpace } from '@/types/drive';
import { nameOf, parentOf, sortEntries } from '../drivePaths';
import type { SpaceInView } from '../driveSpaces';
import { EntryGlyph } from './EntryGlyph';
import { EntryName } from './EntryName';
import { SpacePicker } from './SpaceSwitcher';
import '../Drive.css';
import './FolderPicker.css';

/** What is picked, and the space it is in, as its routes address it. */
export interface PickedEntry {
  space: string;
  entry: DriveEntry;
}

/**
 * One file or folder of the person's Drive, picked from its listing. Pressing
 * a folder opens it and picks it, so either it or something in it can be
 * chosen; the list keeps one height, so walking the folders moves nothing.
 */
export function EntryPicker({ here, picked, onPick }: {
  here: SpaceInView;
  picked: PickedEntry | null;
  onPick: (picked: PickedEntry | null) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [chosen, setChosen] = useState<DriveSpace | null>(null);
  const space = chosen ?? here.space;
  const ref = space ? spaceRef(space) : null;
  // The folders walked into, the last the one listed.
  const [trail, setTrail] = useState<DriveEntry[]>([]);
  const folder = trail.at(-1);
  const list = useDriveList(ref, folder?.path ?? '');
  const failed = !!list.error && !list.data;
  const rows = sortEntries(list.data ?? [], 'name', locale);

  const walk = (next: DriveEntry[]) => {
    setTrail(next);
    const top = next.at(-1);
    onPick(ref && top ? { space: ref, entry: top } : null);
  };
  const press = (entry: DriveEntry) => {
    if (entry.kind === 'folder') walk([...trail, entry]);
    else if (ref) onPick({ space: ref, entry });
  };

  return (
    <div className="flex flex-col gap-2">
      {space && here.several && here.spaces && (
        <SpacePicker
          spaces={here.spaces}
          value={space}
          orgName={here.orgName}
          onPick={(to) => { setChosen(to); setTrail([]); onPick(null); }}
        />
      )}
      <div className="folder-picker-list" data-testid="entry-picker" data-own-scroll="">
        {folder && (
          <button type="button" className="folder-picker-row pl-2" onClick={() => walk(trail.slice(0, -1))}>
            <ArrowLeft className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-icon-muted)' }} aria-hidden="true" />
            <span className="truncate font-medium">{folder.name}</span>
            <span className="sr-only">{t('common.back')}: {nameOf(parentOf(folder.path)) || here.title}</span>
          </button>
        )}
        {failed && (
          <div role="alert"><ListError onRetry={() => void list.refetch()}>{t('drive:errors.loadFailed')}</ListError></div>
        )}
        <div role="listbox" aria-label={t('drive:listLabel')}>
        {list.isPending ? <RowsSkeleton compact />
          : failed ? null
            : rows.length === 0 ? <p className="folder-picker-note">{t(folder ? 'drive:emptyFolder' : 'drive:empty')}</p>
              : rows.map((entry) => {
                const on = picked?.entry.id === entry.id;
                return (
                  <button
                    key={entry.id}
                    type="button"
                    role="option"
                    aria-selected={on}
                    onClick={() => press(entry)}
                    className={cn('folder-picker-row pl-2', on && 'is-picked')}
                  >
                    <EntryGlyph name={entry.name} folder={entry.kind === 'folder'} className="h-3.5 w-3.5 shrink-0 text-(--color-icon-muted)" />
                    <span className="min-w-0 flex-1"><EntryName name={entry.name} folder={entry.kind === 'folder'} /></span>
                    {entry.kind === 'folder' && <ChevronRight className="h-3.5 w-3.5 shrink-0 text-(--color-text-tertiary)" aria-hidden="true" />}
                  </button>
                );
              })}
        </div>
      </div>
    </div>
  );
}
