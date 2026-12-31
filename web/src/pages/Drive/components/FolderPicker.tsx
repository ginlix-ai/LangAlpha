import { useTranslation } from 'react-i18next';
import { Folder, HardDrive, type LucideIcon } from 'lucide-react';
import { ListError } from '@/components/mcp/McpPrimitives';
import { useDriveFolders } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import type { DriveEntry } from '@/types/drive';
import { parentOf, sortEntries } from '../drivePaths';
import './FolderPicker.css';

interface FolderNode {
  path: string;
  name: string;
  depth: number;
}

/** The folders as an indented list, each under its parent, sorted by name. */
function folderRows(folders: DriveEntry[], locale: string): FolderNode[] {
  const byParent = new Map<string, DriveEntry[]>();
  for (const f of folders) {
    const parent = parentOf(f.path);
    byParent.set(parent, [...(byParent.get(parent) ?? []), f]);
  }
  const out: FolderNode[] = [];
  const walk = (parent: string, depth: number) => {
    for (const f of sortEntries(byParent.get(parent) ?? [], 'name', locale)) {
      out.push({ path: f.path, name: f.name, depth });
      walk(f.path, depth + 1);
    }
  };
  walk('', 1);
  return out;
}

interface FolderRowsProps {
  space: string | null;
  /** The root's name, as the crumbs name it. */
  rootName: string;
  /** Reads the folders, and lists them under the root, only while this is on. */
  enabled: boolean;
  /** The folder picked; null when nothing here is. */
  picked: string | null;
  onPick: (path: string) => void;
  here?: string | null;
  hidden?: (path: string) => boolean;
  rootIcon?: LucideIcon;
}

/** A space's root and its folders as a listbox's options (`FolderPicker`, or a list of several spaces). */
export function FolderRows({ space, rootName, enabled, picked, onPick, here = null, hidden, rootIcon = HardDrive }: FolderRowsProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { data: folders, isLoading, error, refetch } = useDriveFolders(space, enabled);
  const rows = folderRows((enabled && folders) || [], locale).filter((f) => !hidden?.(f.path));
  const row = (path: string, name: string, depth: number, root = false) => {
    const Icon = root ? rootIcon : Folder;
    return (
      <button
        key={path || '/'}
        type="button"
        role="option"
        aria-selected={picked === path}
        onClick={() => onPick(path)}
        className={cn('folder-picker-row', picked === path && 'is-picked')}
        style={{ paddingLeft: 8 + depth * 14 }}
      >
        <Icon className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-icon-muted)' }} aria-hidden="true" />
        <span className="truncate">{name}</span>
        {path === here && <span className="folder-picker-here">{t('drive:move.here')}</span>}
      </button>
    );
  };
  return (
    <>
      {row('', rootName, 0, true)}
      {isLoading && <p className="folder-picker-note">{t('common.loading')}</p>}
      {enabled && error && !folders && (
        <div role="alert"><ListError onRetry={() => void refetch()}>{t('drive:errors.loadFailed')}</ListError></div>
      )}
      {rows.map((f) => row(f.path, f.name, f.depth))}
    </>
  );
}

/**
 * The space's root and every folder in it, as a listbox, one picked. `here`
 * marks the folder something already sits in; `hidden` leaves folders out
 * (a folder cannot move inside itself).
 */
export function FolderPicker(props: FolderRowsProps) {
  const { t } = useTranslation();
  return (
    <div className="folder-picker-list" role="listbox" aria-label={t('drive:move.folders')}>
      <FolderRows {...props} />
    </div>
  );
}
