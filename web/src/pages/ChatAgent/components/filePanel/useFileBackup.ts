import { useCallback, useEffect, useRef, useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useLatestRef } from '@/hooks/useLatestRef';
import { queryKeys } from '@/lib/queryKeys';
import type { BackupStatusResponse, Workspace } from '@/types/api';
import { backupWorkspaceFiles, getBackupStatus } from '../../utils/api';
import { useComputers } from '../../hooks/useComputers';
import type { BackupResult } from './types';

/** The least time between two backup-status reads as the file list changes. */
export const STATUS_EVERY_MS = 30_000;

/** What the tree marks while the computer does not back up: nothing. */
const NO_FILES: Set<string> = new Set();

const sameMembers = (set: ReadonlySet<string>, list: readonly string[]) =>
  set.size === list.length && list.every((path) => set.has(path));

/** Backup status + manual backup trigger (skipped entirely in readOnly). */
export function useFileBackup({ workspaceId, files, readOnly, computerId, restoreOffered = false }: {
  workspaceId: string;
  files: string[];
  readOnly?: boolean;
  /** The computer the workspace is on, whose switch says whether it backs up. */
  computerId?: string | null;
  /** A restore offer stands, which holds the backup until it is answered. */
  restoreOffered?: boolean;
}) {
  const queryClient = useQueryClient();
  // The computer's switch from its row, which a toggle patches at once; the
  // status read stands in until the list has it, for the workspace it was
  // read for only.
  const { data: computerData } = useComputers({ enabled: !!computerId && !readOnly });
  const rowSwitch = computerData?.computers?.find((c) => c.computer_id === computerId)?.files_backup;
  const [statusSwitch, setStatusSwitch] = useState<{ workspaceId: string; on: boolean } | null>(null);
  // Backup state
  const [backedUpSet, setBackedUpSet] = useState<Set<string>>(new Set());
  const [modifiedSet, setModifiedSet] = useState<Set<string>>(new Set());
  const [backingUp, setBackingUp] = useState(false);
  const [backupResult, setBackupResult] = useState<BackupResult | null>(null);
  // An earlier result's dismissal must not clear a later one, which may be
  // a list of unsaved files meant to stay until the reader dismisses it.
  const dismissTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const dismissAfter = useCallback((ms: number) => {
    dismissTimer.current = setTimeout(() => setBackupResult(null), ms);
  }, []);
  useEffect(() => () => clearTimeout(dismissTimer.current), []);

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
    if (typeof status.files_backup === 'boolean') setStatusSwitch({ workspaceId, on: status.files_backup });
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

  // An answer counts only while its workspace is still the one shown: one
  // landing after a switch would put another workspace's marks and switch here.
  const shownWorkspace = useLatestRef(workspaceId);
  const takeStatus = useCallback((askedFor: string, status: BackupStatusResponse) => {
    if (askedFor !== shownWorkspace.current) return;
    updateBackupStatus(status);
    noticeStatus(status);
  }, [shownWorkspace, updateBackupStatus, noticeStatus]);

  // Reads of one workspace can overlap (a backup's beside an automatic one)
  // and answer out of order, so an answer older than one already applied is
  // dropped. The button also comes back before its read lands, so an answer
  // asked before the latest backup is dropped even when it lands first: it
  // would mark that backup's files modified again. Both per workspace, since
  // the panel can stay mounted across a switch.
  const lastAsk = useRef(0);
  const lastBackupAsk = useRef(new Map<string, number>());
  const lastApplied = useRef(new Map<string, number>());
  const readStatus = useCallback((askedFor: string, afterBackup: boolean) => {
    const ask = ++lastAsk.current;
    if (afterBackup) lastBackupAsk.current.set(askedFor, ask);
    return getBackupStatus(askedFor)
      .then((status) => {
        if (ask < (lastBackupAsk.current.get(askedFor) ?? 0)) return;
        if (ask < (lastApplied.current.get(askedFor) ?? 0)) return;
        lastApplied.current.set(askedFor, ask);
        takeStatus(askedFor, status);
      })
      .catch(() => {});
  }, [takeStatus]);

  const backupOff = (rowSwitch ?? (statusSwitch?.workspaceId === workspaceId ? statusSwitch.on : undefined)) === false;

  // Automatic reads coalesce: a scan slower than the pace would otherwise see
  // each answer superseded by the next ask and never land. While one is in
  // flight for a workspace a new ask for it only notes that one more is owed,
  // read when it settles if the workspace is still shown and still read
  // automatically (mounted, writable, backed up); switching away and back
  // starts no second scan beside the first.
  const mounted = useRef(false);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  const autoReads = useLatestRef(!readOnly && !backupOff);
  const autoBusy = useRef(new Set<string>());
  const autoOwed = useRef(new Set<string>());
  const readAutomatic = useCallback(function readAutomatic(askedFor: string) {
    if (autoBusy.current.has(askedFor)) {
      autoOwed.current.add(askedFor);
      return;
    }
    autoBusy.current.add(askedFor);
    void readStatus(askedFor, false).finally(() => {
      autoBusy.current.delete(askedFor);
      if (
        autoOwed.current.delete(askedFor)
        && askedFor === shownWorkspace.current
        && mounted.current
        && autoReads.current
      ) {
        readAutomatic(askedFor);
      }
    });
  }, [readStatus, shownWorkspace, autoReads]);

  // Asked on mount and again as the file list changes, at most once per
  // STATUS_EVERY_MS: the answer walks the whole folder on the computer, over
  // the owner's own link when it is their own machine, and a list refreshes
  // far more often than a backup changes. A change inside the window is asked about
  // once at its end. Not asked at all while the computer does not back up,
  // when there is nothing to mark. The window is the workspace's own, so
  // another workspace is asked about at once.
  const lastAsked = useRef<{ workspaceId: string; at: number } | null>(null);
  const trailing = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  useEffect(() => {
    if (!workspaceId || readOnly || backupOff) return;
    const ask = () => {
      lastAsked.current = { workspaceId, at: Date.now() };
      readAutomatic(workspaceId);
    };
    clearTimeout(trailing.current);
    const last = lastAsked.current;
    const wait = last?.workspaceId === workspaceId ? last.at + STATUS_EVERY_MS - Date.now() : 0;
    if (wait <= 0) ask();
    else trailing.current = setTimeout(ask, wait);
    return () => clearTimeout(trailing.current);
  }, [workspaceId, files, readAutomatic, readOnly, backupOff]);

  const handleBackup = useCallback(async () => {
    if (!workspaceId || backingUp) return;
    setBackingUp(true);
    clearTimeout(dismissTimer.current);
    setBackupResult(null);
    let done = false;
    try {
      const result = await backupWorkspaceFiles(workspaceId);
      setBackupResult(result);
      done = true;
      // A clean backup confirms and gets out of the way. One that skipped
      // files stays until dismissed: it is the only place the reader learns
      // which files are not safe.
      if (!result.unsaved_count && !result.unsaved?.length) {
        dismissAfter(3000);
      }
    } catch (err: unknown) {
      const e = err as { response?: { data?: { detail?: string } }; message?: string };
      const msg = e?.response?.data?.detail || e?.message || 'Backup failed';
      setBackupResult({ error: msg });
      dismissAfter(4000);
    }
    // The row carries whether backups keep failing, which this attempt may
    // have cleared or started, and nothing else reads the row again soon.
    // Asked now, not after the file markers below, which walk the folder.
    void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.detail(workspaceId), exact: true });
    // After the try rather than in a `finally`, which the compiler cannot
    // build: the catch above cannot throw, so both paths reach it.
    setBackingUp(false);
    if (done) void readStatus(workspaceId, true);
  }, [workspaceId, backingUp, readStatus, dismissAfter, queryClient]);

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
