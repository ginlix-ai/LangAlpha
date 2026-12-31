import React, { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { FolderPlus, FolderUp, Upload } from 'lucide-react';
import { HeaderButton, ListError } from '@/components/mcp/McpPrimitives';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import { EmptyState } from '@/pages/Plugins/components/EmptyState';
import type { DriveEntry } from '@/types/drive';
import { canKeepHandles, pickWithHandles } from '@/lib/fileHandles';
import { useDriveContext } from '../driveContext';
import { drivePathKey, nameOf, sortEntries, type SortKey } from '../drivePaths';
import { useDriveDrop } from '../useDriveDrop';
import { pickedFiles, type PickedFile } from '../useDriveUpload';
import { Crumbs } from './Crumbs';
import { DriveRow } from './DriveRow';
import { RowsSkeleton } from './RowsSkeleton';
import { DriveViews } from './DriveViews';
import { useNearRows } from '../useNearRows';
import { PaneAction, PaneFrame } from './PaneFrame';
import { SpaceTitle } from './SpaceSwitcher';

type Upload = (files: PickedFile[], dir: string, folders?: string[]) => void;

/** The hidden file and folder pickers, opened from the upload menu and the empty state. */
function useFilePickers(dir: string, upload: Upload) {
  const files = useRef<HTMLInputElement>(null);
  const folder = useRef<HTMLInputElement>(null);
  const onChange = (e: React.ChangeEvent<HTMLInputElement>) => {
    upload(pickedFiles(e.target.files), dir);
    e.target.value = '';
  };
  const inputs = (
    <>
      <input ref={files} type="file" multiple hidden onChange={onChange} />
      {/* React passes unknown attributes through; the folder picker is not in its types. */}
      <input ref={folder} type="file" hidden {...{ webkitdirectory: '', directory: '' }} onChange={onChange} />
    </>
  );
  // Where the browser can keep a handle to each file, its own picker gives one, so an
  // upload the page loses (a reload, a closed tab) can read the file again with one click.
  const pickFiles = async () => {
    if (!canKeepHandles()) return files.current?.click();
    const picked = await pickWithHandles(true);
    if (picked) upload(picked.map(({ file, handle }) => ({ file, relPath: file.name, handle })), dir);
  };
  return { inputs, pickFiles: () => void pickFiles(), pickFolder: () => folder.current?.click() };
}

const SORTS: { key: SortKey; label: string; className: string }[] = [
  { key: 'name', label: 'common.name', className: 'drive-col-name' },
  { key: 'modified', label: 'drive:columns.modified', className: 'drive-col-when' },
  { key: 'size', label: 'drive:columns.size', className: 'drive-col-size' },
];

/** The first rows of a folder, more than a tall window shows, are drawn in full at once. */
const ROWS_AT_ONCE = 50;

function Columns({ sort, onSort }: { sort: SortKey; onSort: (key: SortKey) => void }) {
  const { t } = useTranslation();
  return (
    <div className="drive-columns" role="presentation">
      {SORTS.map((s) => (
        <React.Fragment key={s.key}>
          {s.key === 'size' && <span className="drive-col drive-col-who">{t('drive:columns.by')}</span>}
          <button
            type="button"
            className={cn('drive-col', s.className, sort === s.key && 'is-sorted')}
            onClick={() => onSort(s.key)}
            aria-pressed={sort === s.key}
          >
            {t(s.label)}
          </button>
        </React.Fragment>
      ))}
    </div>
  );
}

/**
 * One folder of the Drive: its crumbs and actions, then its entries, folders
 * first, then the trash link and the usage at its foot.
 */
export function DriveList({ dir, entries, loading, error, openPath, compact, upload, onRetry, foot }: {
  dir: string;
  entries: DriveEntry[] | undefined;
  loading: boolean;
  /** The folder could not be read: a 404 is one that is gone. */
  error: 'gone' | 'failed' | null;
  /** The open file's path, marked in the list. */
  openPath: string | null;
  /** Beside an open file: one column, each row's details on a second line. */
  compact: boolean;
  upload: Upload;
  onRetry: () => void;
  /** Pinned under the rows: the uploads tray, then the trash link and the usage. */
  foot?: React.ReactNode;
}) {
  const { t } = useTranslation();
  const { ask, go, actions, here, within } = useDriveContext();
  const [sort, setSort] = useState<SortKey>('name');
  const drop = useDriveDrop(here.space?.id ?? null, dir, entries, upload, actions.moveInto, here.allows.change);
  const pickers = useFilePickers(dir, upload);
  const locale = useLocale();
  const sorted = entries ? sortEntries(entries, sort, locale) : [];
  const watch = useNearRows();
  // The URL may spell the open file in another case than the listing does.
  const openKey = openPath === null ? null : drivePathKey(openPath);

  let body: React.ReactNode;
  if (error) {
    body = (
      <div className="drive-pane-pad">
        {error === 'gone' ? (
          <>
            <ListError>{t('drive:errors.missing', { name: nameOf(dir) })}</ListError>
            <div className="mt-3"><HeaderButton onClick={() => go({ dir: '' })}>{t('drive:backToRoot')}</HeaderButton></div>
          </>
        ) : (
          <ListError onRetry={onRetry}>{t('drive:errors.loadFailed')}</ListError>
        )}
      </div>
    );
  } else if (loading) {
    body = (
      <>
        {!compact && <Columns sort={sort} onSort={setSort} />}
        <RowsSkeleton compact={compact} />
      </>
    );
  } else if (sorted.length === 0) {
    body = (
      <div className="drive-pane-pad">
        {here.allows.change ? (
          <EmptyState
            message={dir ? t('drive:emptyFolder') : t('drive:empty')}
            action={<HeaderButton variant="primary" icon={Upload} onClick={pickers.pickFiles}>{t('drive:actions.uploadFiles')}</HeaderButton>}
          />
        ) : (
          <EmptyState message={dir ? t('drive:knowledge.emptyFolder') : t('drive:knowledge.empty')} />
        )}
      </div>
    );
  } else {
    body = (
      <>
        {!compact && <Columns sort={sort} onSort={setSort} />}
        <div role="list" data-drive-rows aria-label={t('drive:listLabel')}>
          {sorted.map((entry, i) => (
            <DriveRow
              key={entry.id}
              entry={entry}
              compact={compact}
              active={openKey !== null && drivePathKey(entry.path) === openKey}
              drop={drop}
              atOnce={i < ROWS_AT_ONCE}
              watch={watch}
            />
          ))}
        </div>
      </>
    );
  }

  return (
    <PaneFrame
      title={!within && <SpaceTitle />}
      views={!within && <DriveViews current="files" compact={compact} />}
      compact={compact}
      className={cn('drive-list', compact && 'is-compact', drop.filesOver && 'is-files-over')}
      {...drop.listProps}
      actions={here.allows.change && (
        <>
          <PaneAction icon={FolderPlus} label={t('drive:actions.newFolder')} compact={compact} onClick={() => ask.newFolder(dir)} />
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <PaneAction variant="primary" icon={Upload} label={t('drive:actions.upload')} compact={compact} />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onSelect={pickers.pickFiles}>
                <Upload className="h-3.5 w-3.5" aria-hidden="true" />
                {t('drive:actions.uploadFiles')}
              </DropdownMenuItem>
              <DropdownMenuItem onSelect={pickers.pickFolder}>
                <FolderUp className="h-3.5 w-3.5" aria-hidden="true" />
                {t('drive:actions.uploadFolder')}
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </>
      )}
      below={(
        <>
          <Crumbs dir={dir} drop={drop} compact={compact} />
          {pickers.inputs}
        </>
      )}
      foot={foot}
    >
      {body}
      {drop.filesOver && (
        <div className="drive-drop-hint" aria-hidden="true">
          {t('drive:dropHere', { folder: dir ? nameOf(dir) : here.title })}
        </div>
      )}
    </PaneFrame>
  );
}
