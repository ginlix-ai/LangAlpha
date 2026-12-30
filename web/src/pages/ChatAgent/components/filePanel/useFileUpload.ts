import React, { useCallback, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { holdReload } from '@/lib/reloadHolds';
import { classifyUploadError } from '@/lib/partUpload';
import { uploadToWorkspace } from '../../utils/workspaceUpload';
import type { ComputerAway } from './useComputerAway';
import type { PanelWork } from './usePanelWork';

function uploadErrorMessage(err: unknown, file: globalThis.File, t: TFunction): string {
  const failure = classifyUploadError(err);
  switch (failure.kind) {
    case 'send':
      return t('filePanel:uploadSendFailed');
    // The server's 413 names its own limit; one without a detail came from
    // something in front of it, whose limit this page cannot know.
    case 'tooLarge':
      return t('filePanel:uploadTooLarge', { size: (file.size / (1024 * 1024)).toFixed(1) });
    case 'blocked':
      return t('filePanel:uploadBlocked');
    case 'challenged':
      return t('edgeBlock.challenge');
    case 'refused':
      if (failure.message) return failure.message;
      break;
  }
  return (err instanceof Error && err.message) || t('filePanel:uploadFailed');
}

/** Upload + drag-and-drop state for FilePanel (authenticated mode only —
 * upload has no ApiAdapter override; readOnly panels hide the affordances). */
export function useFileUpload({ workspaceId, work, onRefreshFiles, away }: {
  workspaceId: string;
  work: PanelWork;
  onRefreshFiles?: () => void;
  /** The workspace's computer, while it may be away. */
  away: ComputerAway;
}) {
  const { blockedReason, describe: describeAway } = away;
  const { t } = useTranslation();
  const { put, uploads } = work;
  const { uploadProgress, uploadSaving, uploadError } = work.of(workspaceId);
  const setUploadError = useCallback((error: string | null) => put(workspaceId, { uploadError: error }), [put, workspaceId]);
  const fileInputRef = useRef<HTMLInputElement>(null);

  // Drag-and-drop state
  const [isDragOver, setIsDragOver] = useState(false);
  const dragCounterRef = useRef(0);

  const handleUpload = useCallback(async (file: globalThis.File) => {
    if (!file || !workspaceId || uploads.has(workspaceId)) return;
    if (blockedReason) {
      setUploadError(blockedReason);
      return;
    }
    const ctrl = new AbortController();
    uploads.set(workspaceId, ctrl);
    put(workspaceId, { uploadProgress: 0, uploadSaving: false, uploadError: null });
    const release = holdReload();
    try {
      await uploadToWorkspace(workspaceId, file, {
        signal: ctrl.signal,
        onProgress: (progress) => {
          put(workspaceId, progress.phase === 'saving'
            ? { uploadProgress: null, uploadSaving: true }
            // Parts the store did not get go again, and can be cancelled again.
            : { uploadProgress: progress.percent, uploadSaving: false });
        },
      });
      onRefreshFiles?.();
    } catch (err: unknown) {
      if (!ctrl.signal.aborted) {
        console.error('[FilePanel] Upload failed:', err);
        setUploadError(describeAway(err) ?? uploadErrorMessage(err, file, t));
      }
    } finally {
      release();
      uploads.delete(workspaceId);
      put(workspaceId, { uploadProgress: null, uploadSaving: false });
    }
  }, [workspaceId, put, uploads, setUploadError, onRefreshFiles, blockedReason, describeAway, t]);

  /** Ends an upload still sending; once the workspace is taking the file it runs to the end. */
  const cancelUpload = useCallback(() => uploads.get(workspaceId)?.abort(), [uploads, workspaceId]);

  const handleFileInputChange = useCallback((e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (file) handleUpload(file);
    if (fileInputRef.current) fileInputRef.current.value = '';
  }, [handleUpload]);

  const handleDragEnter = useCallback((e: React.DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
    dragCounterRef.current++;
    if (e.dataTransfer.types.includes('Files')) {
      setIsDragOver(true);
    }
  }, []);

  const handleDragLeave = useCallback((e: React.DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
    dragCounterRef.current--;
    if (dragCounterRef.current === 0) {
      setIsDragOver(false);
    }
  }, []);

  const handleDragOver = useCallback((e: React.DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
  }, []);

  const handleDrop = useCallback((e: React.DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
    dragCounterRef.current = 0;
    setIsDragOver(false);
    const file = e.dataTransfer.files?.[0];
    if (file) handleUpload(file);
  }, [handleUpload]);

  return {
    uploadProgress,
    uploadSaving,
    cancelUpload,
    uploadError,
    setUploadError,
    fileInputRef,
    isDragOver,
    handleUpload,
    handleFileInputChange,
    handleDragEnter,
    handleDragLeave,
    handleDragOver,
    handleDrop,
  };
}
