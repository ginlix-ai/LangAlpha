import { useCallback, useState } from 'react';
import type React from 'react';
import { useTranslation } from 'react-i18next';
import { MoreHorizontal } from 'lucide-react';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { usePrefetchDriveList } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { formatBytes, mediumDate, relativeTime } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { DriveEntry } from '@/types/drive';
import { useDriveContext } from '../driveContext';
import { memoState } from '../memoMarks';
import type { DriveDrop } from '../useDriveDrop';
import type { WatchRow } from '../useNearRows';
import { whoLabel } from '../who';
import { CommentMarker } from './CommentMarker';
import { EntryGlyph } from './EntryGlyph';
import { EntryMenuItems } from './EntryMenuItems';
import { EntryName } from './EntryName';
import { MemoChip, MemoStatus } from './MemoBadges';
import { RowOpener } from './RowOpener';
import { SharedMarker } from './SharedMarker';

/** Moves keyboard focus to the row before or after the one focused. */
function stepFocus(from: HTMLElement, delta: number) {
  const list = from.closest('[data-drive-rows]');
  if (!list) return;
  const rows = Array.from(list.querySelectorAll<HTMLElement>('[data-drive-row]'));
  const at = rows.indexOf(from);
  rows[Math.max(0, Math.min(rows.length - 1, at + delta))]?.focus();
}

interface RowProps {
  entry: DriveEntry;
  compact: boolean;
  active: boolean;
  drop: DriveDrop;
}

/**
 * One entry of a folder. A full row carries two menus, a drag and its markers,
 * so a folder of a thousand took seconds to open: one far from the view rests
 * as its name until it comes near, and then stays full, which keeps its focus
 * and an open menu.
 */
export function DriveRow({ atOnce, watch, ...row }: RowProps & {
  /** Drawn in full from the start. */
  atOnce: boolean;
  watch: WatchRow;
}) {
  const [full, setFull] = useState<false | 'near' | 'focused'>(atOnce && 'near');
  if (row.active && !full) setFull('near');
  const onNear = useCallback((why: 'near' | 'focused') => setFull((was) => was || why), []);
  if (!full) return <RestingRow {...row} watch={watch} onNear={onNear} />;
  return <FullRow {...row} takeFocus={full === 'focused'} />;
}

function dropTarget(entry: DriveEntry, drop: DriveDrop) {
  return entry.kind === 'folder' ? drop.targetProps(entry.path, entry.path, 'rows-and-files') : { isDrop: false };
}

/** A row at rest: its name, at the full row's height. It opens, takes the focus and takes a drop as the full one does. */
function RestingRow({ entry, compact, active, drop, watch, onNear }: RowProps & {
  watch: WatchRow;
  onNear: (why: 'near' | 'focused') => void;
}) {
  const ref = useCallback((el: HTMLDivElement | null) => (el ? watch(el, () => onNear('near')) : undefined), [watch, onNear]);
  const memo = memoState(entry).kind === 'memo';
  const { open } = useDriveContext();
  const { isDrop, ...dropHandlers } = dropTarget(entry, drop);
  return (
    <div
      ref={ref}
      role="listitem"
      className={cn('drive-row is-entry', compact && 'is-compact', memo && 'is-memo', isDrop && 'is-drop')}
      data-testid={`drive-row-${entry.path}`}
      {...dropHandlers}
    >
      <RowOpener
        className="drive-row-main"
        onOpen={() => open(entry)}
        active={active}
        button={{ 'data-drive-row': true, onFocus: () => onNear('focused') }}
      >
        <span className="drive-row-text">
          <span className="drive-row-title"><span className="drive-row-name truncate">{entry.name}</span></span>
          {compact && <span className="drive-row-sub">{memo ? <MemoChip /> : '\u00a0'}</span>}
        </span>
      </RowOpener>
    </div>
  );
}

/**
 * Wide, a row carries columns (when, who, size); beside an open file they fold
 * into a line under the name. A folder row takes drops.
 */
function FullRow({ entry, compact, active, drop, takeFocus }: RowProps & {
  /** It was focused at rest. */
  takeFocus: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const { here: { ref: space, allows }, open, ask, trash } = useDriveContext();
  const prefetchList = usePrefetchDriveList();
  const folder = entry.kind === 'folder';
  const state = memoState(entry);
  const when = relativeTime(entry.modified_at, locale, now);
  const who = whoLabel(t, entry.modified_by);
  const size = folder || entry.size == null ? '' : formatBytes(entry.size, locale);
  const { isDrop, ...dropHandlers } = dropTarget(entry, drop);

  // Dragged, the row is what follows the pointer, not the empty button under it.
  const source = drop.sourceProps(entry);
  const dragSource = {
    ...source,
    onDragStart: (e: React.DragEvent<HTMLElement>) => {
      source.onDragStart(e);
      const row = e.currentTarget.closest<HTMLElement>('.drive-row');
      if (row && typeof e.dataTransfer.setDragImage === 'function') {
        const box = row.getBoundingClientRect();
        e.dataTransfer.setDragImage(row, e.clientX - box.left, e.clientY - box.top);
      }
    },
  };

  const press = {
    // A folder is read from the press, a click's length ahead of its open.
    onPointerDown: folder && space ? (e: React.PointerEvent) => { if (e.button === 0) void prefetchList(space, entry.path); } : undefined,
    ...dragSource,
  };

  const onKeyDown = (e: React.KeyboardEvent<HTMLElement>) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      stepFocus(e.currentTarget, e.key === 'ArrowDown' ? 1 : -1);
    } else if (!allows.change) {
      // Neither renamed nor trashed where nothing changes.
    } else if (e.key === 'F2') {
      e.preventDefault();
      ask.rename(entry);
    } else if (e.key === 'Delete' || (e.key === 'Backspace' && (e.metaKey || e.ctrlKey))) {
      e.preventDefault();
      trash(entry);
    }
  };

  return (
    <ContextMenu>
      <ContextMenuTrigger asChild>
        <div
          role="listitem"
          className={cn('drive-row is-entry', compact && 'is-compact', state.kind === 'memo' && 'is-memo', active && 'is-active', isDrop && 'is-drop')}
          data-testid={`drive-row-${entry.path}`}
          {...dropHandlers}
        >
          <RowOpener
            className="drive-row-main"
            onOpen={() => open(entry)}
            active={active}
            button={{ 'data-drive-row': true, onKeyDown, autoFocus: takeFocus }}
            press={press}
          >
            <EntryGlyph name={entry.name} folder={folder} className="drive-row-icon" />
            <span className="drive-row-text">
              <span className="drive-row-title">
                <EntryName name={entry.name} folder={folder} className="drive-row-name" />
                {!folder && <SharedMarker entry={entry} />}
                {!folder && <CommentMarker entry={entry} />}
                {/* Beside a file the column is narrow: the memo's marks go under the name, which keeps the width. */}
                {state.kind === 'memo' && !compact && (
                  <>
                    <MemoChip />
                    <MemoStatus mark={state.mark} head={entry.version} />
                  </>
                )}
              </span>
              {compact && (
                <span className="drive-row-sub">
                  {state.kind === 'memo' && (
                    <span className="drive-row-marks">
                      <MemoChip />
                      <MemoStatus mark={state.mark} head={entry.version} />
                    </span>
                  )}
                  <span className="drive-row-facts">{[when, who, size].filter(Boolean).join(' · ')}</span>
                </span>
              )}
            </span>
            {!compact && (
              <>
                <span className="drive-col drive-col-when" title={mediumDate(new Date(entry.modified_at), locale)}>{when}</span>
                <span className="drive-col drive-col-who" title={who}>{who}</span>
                <span className="drive-col drive-col-size">{size}</span>
              </>
            )}
          </RowOpener>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button type="button" className="drive-row-kebab tap-target" aria-label={t('drive:actions.more', { name: entry.name })}>
                <MoreHorizontal className="h-4 w-4" aria-hidden="true" />
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <EntryMenuItems entry={entry} parts={{ Item: DropdownMenuItem, Separator: DropdownMenuSeparator }} />
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </ContextMenuTrigger>
      <ContextMenuContent>
        <EntryMenuItems entry={entry} parts={{ Item: ContextMenuItem, Separator: ContextMenuSeparator }} />
      </ContextMenuContent>
    </ContextMenu>
  );
}
