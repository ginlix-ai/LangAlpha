import { useCallback, useEffect, useEffectEvent, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { apiErrorReason } from '@/api/errors';
import { deleteWorkspaceFiles } from '../../utils/api';
import type { ComputerAway } from './useComputerAway';
import type { PanelWork } from './usePanelWork';

/** Multi-select mode + two-step delete for FilePanel (authenticated mode only —
 * delete has no ApiAdapter override; readOnly panels hide the affordances). */
export function useFileSelection({ workspaceId, work, filteredSortedFiles, targetDirectory, onRefreshFiles, onDeleted, away }: {
  workspaceId: string;
  work: PanelWork;
  filteredSortedFiles: string[];
  targetDirectory?: string | null;
  onRefreshFiles?: () => void;
  /** The paths the server confirmed gone, so open state on them can follow. */
  onDeleted?: (paths: string[]) => void;
  /** The workspace's computer, while it may be away. */
  away: ComputerAway;
}) {
  const describeAway = away.describe;
  const { t } = useTranslation();
  // Selection / delete state
  const [selectMode, setSelectMode] = useState(false);
  const [selectedPaths, setSelectedPaths] = useState<Set<string>>(new Set());
  const { put } = work;
  const { deleteLoading, deleteError, deletedPaths } = work.of(workspaceId);
  const setDeleteError = useCallback((error: string | null) => put(workspaceId, { deleteError: error }), [put, workspaceId]);
  const [deleteConfirm, setDeleteConfirm] = useState(false);

  // Where the last plain click landed, which is the far end a shift-click
  // measures its range from.
  const anchor = useRef<string | null>(null);

  const toggleSelect = useCallback((path: string) => {
    anchor.current = path;
    setSelectedPaths((prev) => {
      const next = new Set(prev);
      next.has(path) ? next.delete(path) : next.add(path);
      return next;
    });
  }, []);

  /**
   * Select everything between the anchor and `path`, in the order the reader
   * sees — `ordered` is the visible rows, not the sorted list, because the
   * tree groups by directory and a range means what the eye spans.
   */
  const selectRange = useCallback((path: string, ordered: string[]) => {
    const from = anchor.current;
    const start = from ? ordered.indexOf(from) : -1;
    const end = ordered.indexOf(path);
    if (end < 0) return;
    if (start < 0) {
      anchor.current = path;
      setSelectedPaths((prev) => new Set(prev).add(path));
      return;
    }
    const span = ordered.slice(Math.min(start, end), Math.max(start, end) + 1);
    setSelectedPaths((prev) => {
      const next = new Set(prev);
      span.forEach((p) => next.add(p));
      return next;
    });
  }, []);

  const toggleSelectAll = useCallback(() => {
    setSelectedPaths((prev) => {
      if (prev.size === filteredSortedFiles.length) return new Set<string>();
      return new Set(filteredSortedFiles);
    });
  }, [filteredSortedFiles]);

  const toggleDirSelect = useCallback((dirFiles: string[]) => {
    setSelectedPaths((prev) => {
      const next = new Set(prev);
      const allSelected = dirFiles.every((f) => next.has(f));
      dirFiles.forEach((f) => (allSelected ? next.delete(f) : next.add(f)));
      return next;
    });
  }, []);

  const exitSelectMode = useCallback(() => {
    anchor.current = null;
    setSelectMode(false);
    setSelectedPaths(new Set());
    setDeleteError(null);
    setDeleteConfirm(false);
  }, [setDeleteError]);

  const handleDelete = useCallback(() => {
    if (selectedPaths.size === 0) return;
    if (!deleteConfirm) {
      setDeleteConfirm(true);
      return;
    }
    const paths = Array.from(selectedPaths);
    exitSelectMode();
    put(workspaceId, { deleteLoading: true, deleteError: null });
    deleteWorkspaceFiles(workspaceId, paths)
      .then((result: { deleted?: string[]; errors?: unknown[] }) => {
        const { deleted } = result;
        if (deleted?.length) put(workspaceId, (now) => ({ deletedPaths: [...now.deletedPaths, ...deleted] }));
        if (result.errors?.length && result.errors.length > 0) {
          setDeleteError(t('filePanel:deletePartialFail', { count: result.errors.length }));
        }
      })
      .catch((err: unknown) => {
        setDeleteError(describeAway(err) ?? apiErrorReason(err, t) ?? t('filePanel:deleteFailed'));
      })
      .finally(() => {
        put(workspaceId, { deleteLoading: false });
        onRefreshFiles?.();
      });
  }, [selectedPaths, workspaceId, deleteConfirm, exitSelectMode, put, setDeleteError, onRefreshFiles, describeAway, t]);

  // Taken by the panel on screen, not by the one that asked: the reader may
  // have left while it ran, and the tabs restored here would still hold them.
  const takeDeleted = useEffectEvent((paths: readonly string[]) => {
    onDeleted?.([...paths]);
    // Another delete may have landed since these were read.
    put(workspaceId, (now) => ({ deletedPaths: now.deletedPaths.filter((path) => !paths.includes(path)) }));
  });
  useEffect(() => {
    if (deletedPaths.length) takeDeleted(deletedPaths);
  }, [deletedPaths]);

  useEffect(() => {
    if (!deleteConfirm) return;
    const timer = setTimeout(() => setDeleteConfirm(false), 4000);
    return () => clearTimeout(timer);
  }, [deleteConfirm]);

  // On a move to another folder, not on mounting in one: a delete that failed
  // while the panel was elsewhere is still to be read.
  const directory = useRef(targetDirectory);
  useEffect(() => {
    if (directory.current === targetDirectory) return;
    directory.current = targetDirectory;
    exitSelectMode();
  }, [targetDirectory, exitSelectMode]);

  return {
    selectMode,
    setSelectMode,
    selectedPaths,
    deleteLoading,
    deleteError,
    setDeleteError,
    deleteConfirm,
    toggleSelect,
    selectRange,
    toggleSelectAll,
    toggleDirSelect,
    exitSelectMode,
    handleDelete,
  };
}

export type FileSelection = ReturnType<typeof useFileSelection>;
