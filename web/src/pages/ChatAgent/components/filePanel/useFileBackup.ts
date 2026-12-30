import { useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { useLatestRef } from '@/hooks/useLatestRef';
import { queryKeys } from '@/lib/queryKeys';
import type { BackupStatusResponse, Workspace } from '@/types/api';
import { backupWorkspaceFiles, getBackupStatus } from '../../utils/api';
import { useComputers } from '../../hooks/useComputers';
import type { BackupResult } from './types';
import type { PanelWork } from './usePanelWork';

/** The least time between two backup-status reads as the file list changes. */
export const STATUS_EVERY_MS = 30_000;

/** What the tree marks while the computer does not back up: nothing. */
const NO_FILES: Set<string> = new Set();

const sameMembers = (set: ReadonlySet<string>, list: readonly string[]) =>
  set.size === list.length && list.every((path) => set.has(path));

/** Backup status + manual backup trigger (skipped entirely in readOnly). */
export function useFileBackup({ workspaceId, work, files, readOnly, computerId, restoreOffered = false }: {
  workspaceId: string;
  work: PanelWork;
  files: string[];
  readOnly?: boolean;
  /** The computer the workspace is on, whose switch says whether it backs up. */
  computerId?: string | null;
  /** A restore offer stands, which holds the backup until it is answered. */
  restoreOffered?: boolean;
}) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  // The computer's switch from its row, which a toggle patches at once; the
  // status read stands in until the list has it.
  const { data: computerData } = useComputers({ enabled: !!computerId && !readOnly });
  const rowSwitch = computerData?.computers?.find((c) => c.computer_id === computerId)?.files_backup;
  const [statusSwitch, setStatusSwitch] = useState<boolean | null>(null);
  // Backup state
  const [backedUpSet, setBackedUpSet] = useState<Set<string>>(new Set());
  const [modifiedSet, setModifiedSet] = useState<Set<string>>(new Set());
  const { put } = work;
  const { backingUp, backupResult, backupsDone } = work.of(workspaceId);
  const setBackupResult = useCallback((result: BackupResult | null) => put(workspaceId, { backupResult: result }), [put, workspaceId]);
  // An earlier result's dismissal must not clear a later one, which may be
  // a list of unsaved files meant to stay until the reader dismisses it.
  const dismissAfter = useCallback((result: BackupResult, ms: number) => {
    setTimeout(() => put(workspaceId, (now) => (now.backupResult === result ? { backupResult: null } : {})), ms);
  }, [put, workspaceId]);

  // Asked again after every file list, and usually unchanged: an equal answer
  // keeps the old sets so the tree is not re-rendered for nothing.
  const updateBackupStatus = useCallback((data: { backed_up?: string[]; modified?: string[] }) => {
    const backedUp = data.backed_up || [];
    const modified = data.modified || [];
    setBackedUpSet((prev) => (sameMembers(prev, backedUp) ? prev : new Set(backedUp)));
    setModifiedSet((prev) => (sameMembers(prev, modified) ? prev : new Set(modified)));
  }, []);

  // The status can learn of an offer before the workspace row does: the
  // listing it follows may be what found the folder gone. The row is what
  // shows the offer, so it is read again when the two disagree.
  const noticeStatus = useCallback((status: BackupStatusResponse) => {
    if (typeof status.files_backup === 'boolean') setStatusSwitch(status.files_backup);
    if (status.files_restore_offered_at === undefined) return;
    const key = queryKeys.workspaces.detail(workspaceId);
    const row = queryClient.getQueryData<Workspace>(key);
    // The two endpoints spell UTC differently ('+00:00' and 'Z'), so the
    // instants are compared, not the strings.
    const instant = (at: string | null | undefined) => (at ? Date.parse(at) : null);
    if (row && instant(row.files_restore_offered_at) !== instant(status.files_restore_offered_at)) {
      void queryClient.invalidateQueries({ queryKey: key, exact: true });
    }
  }, [queryClient, workspaceId]);

  // Reads can overlap (a backup's beside an automatic one)
  // and answer out of order, so an answer older than one already applied is
  // dropped. The button also comes back before its read lands, so an answer
  // asked before the latest backup is dropped even when it lands first: it
  // would mark that backup's files modified again.
  const lastAsk = useRef(0);
  const lastBackupAsk = useRef(0);
  const lastApplied = useRef(0);
  const readStatus = useCallback((afterBackup: boolean) => {
    const ask = ++lastAsk.current;
    if (afterBackup) lastBackupAsk.current = ask;
    return getBackupStatus(workspaceId)
      .then((status) => {
        if (ask < lastBackupAsk.current || ask < lastApplied.current) return;
        lastApplied.current = ask;
        updateBackupStatus(status);
        noticeStatus(status);
      })
      .catch(() => {});
  }, [workspaceId, updateBackupStatus, noticeStatus]);

  const backupOff = (rowSwitch ?? statusSwitch) === false;

  // Automatic reads coalesce: a scan slower than the pace would otherwise see
  // each answer superseded by the next ask and never land. While one is in
  // flight a new ask only notes that one more is owed, read when it settles if
  // the workspace is still read automatically (mounted, writable, backed up).
  const mounted = useRef(false);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  const autoReads = useLatestRef(!readOnly && !backupOff);
  const autoBusy = useRef(false);
  const autoOwed = useRef(false);
  const readAutomatic = useCallback(function readAutomatic() {
    autoOwed.current = autoBusy.current;
    if (autoBusy.current) return;
    autoBusy.current = true;
    void readStatus(false).finally(() => {
      autoBusy.current = false;
      if (autoOwed.current && mounted.current && autoReads.current) readAutomatic();
    });
  }, [readStatus, autoReads]);

  // Asked on mount and again as the file list changes, at most once per
  // STATUS_EVERY_MS: the answer walks the whole folder on the computer, over
  // the owner's own link when it is their own machine, and a list refreshes
  // far more often than a backup changes. A change inside the window is asked about
  // once at its end. Not asked at all while the computer does not back up,
  // when there is nothing to mark.
  const lastAsked = useRef<number | null>(null);
  const trailing = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  useEffect(() => {
    if (!workspaceId || readOnly || backupOff) return;
    const ask = () => {
      lastAsked.current = Date.now();
      readAutomatic();
    };
    clearTimeout(trailing.current);
    const wait = lastAsked.current === null ? 0 : lastAsked.current + STATUS_EVERY_MS - Date.now();
    if (wait <= 0) ask();
    else trailing.current = setTimeout(ask, wait);
    return () => clearTimeout(trailing.current);
  }, [workspaceId, files, readAutomatic, readOnly, backupOff]);

  const handleBackup = useCallback(async () => {
    if (!workspaceId || backingUp) return;
    put(workspaceId, { backingUp: true, backupResult: null });
    let done = false;
    try {
      const result = await backupWorkspaceFiles(workspaceId);
      setBackupResult(result);
      done = true;
      // A clean backup confirms and gets out of the way. One that skipped
      // files stays until dismissed: it is the only place the reader learns
      // which files are not safe.
      if (!result.unsaved_count && !result.unsaved?.length) {
        dismissAfter(result, 3000);
      }
    } catch (err: unknown) {
      const e = err as { response?: { data?: { detail?: string } }; message?: string };
      const msg = e?.response?.data?.detail || e?.message || t('filePanel:backupFailed');
      const failed = { error: msg };
      setBackupResult(failed);
      dismissAfter(failed, 4000);
    }
    // The row carries whether backups keep failing, which this attempt may
    // have cleared or started, and nothing else reads the row again soon.
    // Asked now, not after the file markers below, which walk the folder.
    void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.detail(workspaceId), exact: true });
    // After the try rather than in a `finally`, which the compiler cannot
    // build: the catch above cannot throw, so both paths reach it.
    put(workspaceId, (now) => ({ backingUp: false, backupsDone: now.backupsDone + (done ? 1 : 0) }));
  }, [workspaceId, backingUp, put, setBackupResult, dismissAfter, queryClient, t]);

  // Read by the panel on screen, not by the one that started the backup: the
  // reader may have left and come back while it ran.
  const backupsSeen = useRef(backupsDone);
  useEffect(() => {
    if (backupsSeen.current === backupsDone) return;
    backupsSeen.current = backupsDone;
    void readStatus(true);
  }, [backupsDone, readStatus]);

  return {
    // A switch turned off leaves the last answer behind, which nothing asks
    // again to clear: files edited since would still read as backed up.
    backedUpSet: backupOff ? NO_FILES : backedUpSet,
    modifiedSet: backupOff ? NO_FILES : modifiedSet,
    backingUp,
    backupResult,
    setBackupResult,
    handleBackup,
    /** The computer does not back up: there is nothing to back up now, and no report to show. */
    backupOff,
    /** Backing up now would only be refused: the switch is off, or an offer holds the backup. */
    canBackUp: !backupOff && !restoreOffered,
  };
}

export type FileBackup = ReturnType<typeof useFileBackup>;
