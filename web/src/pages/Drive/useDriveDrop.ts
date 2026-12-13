import { useState } from 'react';
import type React from 'react';
import type { DriveEntry } from '@/types/drive';
import { isWithin, parentOf } from './drivePaths';
import { collectDropped, type PickedFile } from './useDriveUpload';

/**
 * The type a row picked up inside the page is carried under, its payload the
 * row's path. The type names the row's space, so a row dragged from a window
 * on another space is no row here: its path names another file in this one.
 * A browser lower-cases a type it is handed.
 */
const rowType = (space: string) => `application/x-langalpha-drive-path.${space}`.toLowerCase();

type Upload = (files: PickedFile[], dir: string, folders?: string[]) => void;
type MoveInto = (entry: DriveEntry, folder: string) => Promise<unknown>;

/**
 * Dragging on a folder's list. Files from the machine dropped anywhere on it
 * go up into the folder, or into the folder row they land on; a row dragged
 * onto a folder row or a crumb moves there. `filesOver` counts enters and
 * leaves, since a drag crossing the list's children leaves and enters it
 * again at every edge. `space` is the id of the space the list shows, null
 * until it is read. A space that does not `change` (a knowledge base) takes
 * no drop and lends no row.
 */
export function useDriveDrop(space: string | null, dir: string, entries: DriveEntry[] | undefined, upload: Upload, moveInto: MoveInto, change: boolean) {
  const [depth, setDepth] = useState(0);
  const [target, setTarget] = useState<string | null>(null);
  const rows = space === null || !change ? null : rowType(space);
  /** Whether a drag carries one of this space's rows (not files from the desktop, nor another space's row). */
  const carriesRow = (e: React.DragEvent) => rows !== null && e.dataTransfer.types.includes(rows);

  const dropOn = async (data: DataTransfer, folder: string) => {
    const dragged = rows === null ? '' : data.getData(rows);
    if (dragged) {
      if (isWithin(folder, dragged) || parentOf(dragged) === folder) return;
      const entry = entries?.find((e) => e.path === dragged);
      if (entry) await moveInto(entry, folder);
      return;
    }
    if (change && data.types.includes('Files')) {
      const { files, folders } = await collectDropped(data);
      upload(files, folder, folders);
    }
  };

  const hasFiles = (e: React.DragEvent) => change && e.dataTransfer.types.includes('Files');

  /** The list as a whole: files dropped on it go into the folder in view. */
  const listProps = {
    onDragEnter: (e: React.DragEvent) => {
      if (hasFiles(e)) setDepth((n) => n + 1);
    },
    onDragLeave: (e: React.DragEvent) => {
      if (hasFiles(e)) setDepth((n) => Math.max(0, n - 1));
    },
    onDragOver: (e: React.DragEvent) => {
      if (!hasFiles(e)) return;
      e.preventDefault();
      e.dataTransfer.dropEffect = 'copy';
    },
    onDrop: (e: React.DragEvent) => {
      if (!hasFiles(e)) return;
      e.preventDefault();
      setDepth(0);
      void dropOn(e.dataTransfer, dir);
    },
  };

  /**
   * A folder a drop can land on: a row takes rows and files, a crumb rows
   * only. `key` tells a crumb from the row of the same folder.
   */
  const targetProps = (folder: string, key: string, accepts: 'rows' | 'rows-and-files') => ({
    isDrop: target === key,
    onDragOver: (e: React.DragEvent) => {
      const files = accepts === 'rows-and-files' && hasFiles(e);
      if (!carriesRow(e) && !files) return;
      e.preventDefault();
      e.stopPropagation();
      e.dataTransfer.dropEffect = files ? 'copy' : 'move';
      if (target !== key) setTarget(key);
    },
    onDragLeave: () => {
      if (target === key) setTarget(null);
    },
    onDrop: (e: React.DragEvent) => {
      e.preventDefault();
      e.stopPropagation();
      setTarget(null);
      setDepth(0);
      void dropOn(e.dataTransfer, folder);
    },
  });

  /** A row that can be picked up and dropped on a folder. */
  const sourceProps = (entry: DriveEntry) => ({
    draggable: change,
    onDragStart: (e: React.DragEvent) => {
      if (rows === null) return;
      e.dataTransfer.setData(rows, entry.path);
      e.dataTransfer.effectAllowed = 'move';
    },
  });

  return { filesOver: depth > 0, listProps, targetProps, sourceProps, carriesRow };
}

export type DriveDrop = ReturnType<typeof useDriveDrop>;
