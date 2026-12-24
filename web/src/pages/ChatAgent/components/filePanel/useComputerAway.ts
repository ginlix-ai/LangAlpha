import { useCallback, useEffect, useMemo, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useComputer } from '../../hooks/useComputers';
import type { FilesSource } from '../../hooks/useWorkspaceFiles';
import type { Workspace } from '@/types/api';
import {
  awayMachineOf, awayRetryMessage, awayRetryText, backupCode, backupShownText, failingBackup, stoppedBackupText,
} from '../../utils/computerAway';
import { backupDay } from '../backupAge';
import type { ReadFrom } from '../../utils/api/readFrom';
import type { FileError } from './fileErrors';

/** What the hooks that change files need to know of a computer that is away. */
export interface ComputerAway {
  /** Why no change can be made now; null while the computer answers. */
  blockedReason: string | null;
  /** Words for a computer that did not answer, from a request it refused or
   *  the connect code a backup read carries; null for anything else. */
  describe: (cause: unknown) => string | null;
}

/** A computer that always answers, for a hook used where none can be away. */
export const NOT_AWAY: ComputerAway = { blockedReason: null, describe: () => null };

/** The panel's view of its computer being away, worded for that machine. */
export interface PanelAway extends ComputerAway {
  /** The open file's error, a computer that did not answer worded for it. */
  fileError: FileError | null;
  /** The listing's error: the machine's words when it failed with no backup. */
  filesError: string | null;
  /** Says the files shown are the backup, and of when; null for live files. */
  backupNotice: string | null;
  /** Says routine backups have not completed since a day, and why; null while they do. */
  backupFailing: string | null;
}

/**
 * Everything the file panel derives from where its files come from: the
 * listing's source, or the open file's body read from the backup since,
 * which stands for it until the listing catches up.
 */
export function useComputerAway({
  filesSource, bodyFrom, fileError, filesError, computerId, backup = null, invalidate,
}: {
  filesSource: FilesSource | null;
  /** The workspace's backup: its last complete pass, which the notice
   *  names, and whether passes are failing. */
  backup?: Pick<Workspace, 'files_backed_up_at' | 'files_backup_failing'> | null;
  /** Where the open file's body came from. */
  bodyFrom: ReadFrom | undefined;
  fileError: FileError | null;
  filesError: string | null;
  computerId: string | null;
  /** Drops what the panel read, all of it or one path, so it is read again. */
  invalidate: (path?: string) => void;
}): PanelAway {
  const { t } = useTranslation();
  const locale = useLocale();
  const { data: computer } = useComputer(computerId);
  const listedBackup = filesSource?.kind === 'backup';
  const failed = filesSource?.kind === 'failed' ? filesSource.unreachable : null;
  // The connect code of a computer that is away, and whether a backup stands in.
  const awayCode = failed ?? (listedBackup ? filesSource.unreachable : null) ?? backupCode(bodyFrom);
  const shownCode = failed ? null : awayCode;
  const machine = useMemo(() => awayMachineOf(computer), [computer]);
  const shownFileError = useMemo(
    () => (fileError?.category === 'computer_unreachable' && fileError.code
      ? { ...fileError, message: awayRetryText(t, fileError.code, machine) }
      : fileError),
    [fileError, machine, t],
  );
  // The backup stands in for reading only: a change made to it would be lost.
  const blockedReason = awayCode ? awayRetryText(t, awayCode, machine) : null;
  const describe = useCallback(
    (cause: unknown) => (typeof cause === 'string' ? awayRetryText(t, cause, machine) : awayRetryMessage(cause, t, machine)),
    [t, machine],
  );
  // What was read from the backup is read again live once the machine answers.
  const shownBackup = useRef(shownCode);
  useEffect(() => {
    if (shownBackup.current && !shownCode) invalidate();
    shownBackup.current = shownCode;
  }, [shownCode, invalidate]);

  const failing = failingBackup(backup);
  const backupShown = !!shownCode || listedBackup;
  // The clock only names a day here, so it ticks only while one is shown.
  const now = useNow(60_000, backupShown || !!failing);
  const when = backupDay(backup?.files_backed_up_at, locale, now);
  const backupFailing = failing
    ? t(`filePanel:backupFailing.${failing.reason}`, { when: backupDay(failing.since, locale, now) })
    : null;
  const backupNotice = shownCode
    ? backupShownText(t, shownCode, machine, when)
    : listedBackup ? stoppedBackupText(t, machine, when) : null;

  return useMemo(() => ({
    blockedReason,
    describe,
    fileError: shownFileError,
    filesError: failed ? blockedReason : filesError,
    backupNotice,
    backupFailing,
  }), [blockedReason, describe, shownFileError, failed, filesError, backupNotice, backupFailing]);
}
