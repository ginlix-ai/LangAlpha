/**
 * The machine-level mutations: create, start and stop, rename, change spec,
 * make primary, turning always-on off, remove.
 *
 * These used to hang off a workspace's menu, but tier and always-on are the
 * computer's, and every workspace on it changes with them. They are addressed
 * by computer id here, and every success refreshes both the machine rows and
 * the workspace rows, which repeat the machine's values.
 */
import { useCallback } from 'react';
import { useMutation, useQueryClient, type QueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';

import { toast } from '@/components/ui/use-toast';
import { queryKeys } from '@/lib/queryKeys';
import type {
  Computer,
  ComputerCreate,
  ComputerReconnectTarget,
  ComputerReinstall,
  ComputerRemoval,
  ComputerRemoveResponse,
  ComputersResponse,
  ComputerSize,
  ResourceTier,
} from '@/types/api';

import {
  createComputer,
  deleteComputer,
  makeComputerPrimary,
  reconnectComputer,
  reinstallComputer,
  renameComputer,
  setComputerAlwaysOn,
  setComputerFilesBackup,
  setComputerSpec,
  archiveComputer,
  startComputer,
  stopComputer,
  type RemovalMove,
} from '../utils/api';
import { apiErrorObject, apiErrorReason, apiErrorStatus, isClientError } from '@/api/errors';
import { entitlementErrorMessage } from '../utils/entitlementErrors';
import { releaseRemoteControl } from './useRemoteControl';
import { nameTakenBy } from '../utils/computerName';
import { normalizeTier, tierLabel } from '../components/tierUi';
import { closeComputerSpec } from './computerPanelStore';
import {
  addComputerRow,
  cachedComputer,
  cachedComputerList,
  CREATE_COMPUTER_MUTATION_KEY,
  fetchComputerList,
  invalidateMachine,
  invalidateMachineStorage,
  patchComputerRow,
  patchComputerStatusInCaches,
  RECONNECT_COMPUTER_MUTATION_KEY,
  removeComputerRow,
} from './useComputers';
import { clearComputerRemoval, followRemoval, forgetRemoval, isRemovalActive } from './useComputerRemoval';
import { isMoveShown, seedWorkspaceMove, watchMove } from './useWorkspaceMove';
import { forgetDeletedWorkspace, invalidateWorkspaceMembership } from './workspaceRowActions';

export type PowerAction = 'start' | 'stop' | 'archive';

export interface RemoveComputerVariables {
  computerId: string;
  name: string;
  removeKey: boolean;
  /** The workspaces on it the user was shown, deleted before it is removed. */
  workspaceIds: readonly string[];
  /** Also delete the app's files from a machine the user brought. */
  deleteFiles: boolean;
  /** Its root folder, named when the files' outcome is told. */
  folder?: string | null;
  fingerprint?: string | null;
  /** For the primary: the computer Home moves to first, the removal following once it has. */
  homeTo?: string;
  /** The workspaces that move elsewhere first instead of being deleted. */
  move?: RemovalMove;
  /** Stop the chats and commands running on it first, once a refusal named them. */
  stopRunning?: boolean;
}

/** A thread whose work keeps a computer from being removed; neither is said where it is another member's. */
export interface RunningThread {
  thread_id: string | null;
  title: string | null;
}

/** The threads a refused remove named as running on the computer; empty when work there is not why. */
export function runningOnComputer(err: unknown): RunningThread[] {
  const running = apiErrorObject(err)?.running;
  return Array.isArray(running) ? (running as RunningThread[]) : [];
}

/**
 * How a removal went. `kept` says why the computer stays once Home's move
 * off it ended, with the computer Home is on by then; null when it went.
 */
export interface RemoveOutcome extends ComputerRemoveResponse {
  workspaces_deleted: string[];
  kept: { removal: ComputerRemoval; home: string } | null;
}

type Translate = ReturnType<typeof useTranslation>['t'];

export interface ReconnectComputerVariables {
  computerId: string;
  ssh: ComputerReconnectTarget;
  /** What the pairing found there: the host key's fingerprint, and whether a helper answered. */
  fingerprint: string;
  helper: boolean;
}

/** The row's `ssh` once it is reached at `target`, ahead of the server's next read of it. */
function reconnectedSsh(row: Computer, { ssh: target, fingerprint, helper }: ReconnectComputerVariables): Computer['ssh'] {
  if (!row.ssh) return row.ssh;
  const tunnel = !!target.tunnel_id;
  return {
    ...row.ssh,
    host: target.host,
    port: target.port,
    username: target.username,
    fingerprint,
    helper,
    tunnel,
    tunnel_connected: tunnel ? true : null,
    paired_elsewhere: false,
  };
}

/** What became of the app's files on the machine; undefined when they were not asked to go. */
function filesRemovalNote(
  files: ComputerRemoveResponse['files'],
  folder: string | null | undefined,
  t: Translate,
): string | undefined {
  if (!files) return undefined;
  if (files.outcome === 'unreached') {
    return t('computer.filesUnreached', 'We could not reach the machine, so its files are still there.');
  }
  if (files.outcome === 'failed') {
    return t('computer.filesFailed', 'We could not finish deleting its files from the machine.');
  }
  return [
    t('computer.filesDeleted', 'Its files were deleted from the machine.'),
    files.root_kept && folder
      ? t('computer.filesRootKept', '{{folder}} stays, since it holds files of yours.', { folder })
      : null,
    files.runtime_kept ? t('computer.filesRuntimeKept', '~/.langalpha stays, since another computer uses it.') : null,
  ].filter(Boolean).join(' ');
}

/** What became of our key line, in a sentence or two; undefined when there is nothing to say. */
function keyRemovalNote(key: ComputerRemoveResponse['key'] | undefined, t: Translate): string | undefined {
  if (!key) return undefined;
  const byHand =
    key.comment && key.fingerprint
      ? ` ${t(
          'computer.keyRemoveYourself',
          'To remove it yourself, delete the line ending in {{comment}} from ~/.ssh/authorized_keys. Its fingerprint is {{fingerprint}}.',
          { comment: key.comment, fingerprint: key.fingerprint },
        )}`
      : '';
  switch (key.outcome) {
    case 'removed':
      return t('computer.keyRemoved', 'We also removed our key from ~/.ssh/authorized_keys.');
    case 'kept':
      return t('computer.keyKept', 'Our key stays in ~/.ssh/authorized_keys, since {{computer}} still logs in with it.', {
        computer: key.used_by ?? '',
      });
    case 'skipped':
      return t('computer.keySkipped', 'We could not safely remove our key, so it still lets us log in there.') + byHand;
    case 'unreached':
      return t('computer.keyUnreached', 'We could not reach the machine, so our key is still there.') + byHand;
    default:
      return undefined;
  }
}

/** The Claude Code token left on the machine, for its owner to delete; undefined when none is. */
function tokenRemovalNote(token: ComputerRemoveResponse['token'], t: Translate): string | undefined {
  switch (token?.outcome) {
    case 'unreached':
      return t(
        'computer.tokenUnreached',
        'We could not reach the machine, so its Claude Code token is still there. To remove it yourself, delete {{path}} on it.',
        { path: token.path },
      );
    case 'failed':
      return t(
        'computer.tokenRemoveFailed',
        'We could not remove its Claude Code token from the machine. To remove it yourself, delete {{path}} on it.',
        { path: token.path },
      );
    default:
      return undefined;
  }
}

/**
 * What is running that holds Home on the computer being removed, or null for
 * any other refusal of its move. The server's sentence is about moving a
 * workspace, and Home is not among the workspaces the confirmation lists.
 */
function homeHeldMessage(code: string | undefined, t: Translate): string | null {
  switch (code) {
    case 'turn_active':
      return t(
        'computer.removeRefused.turnActive',
        'A chat in Home is still running. Wait for it to finish or stop it, then remove this computer.',
      );
    case 'command_running':
      return t(
        'computer.removeRefused.commandRunning',
        'A command is still running on this computer. Wait for it to end or stop it in its chat, then remove this computer.',
      );
    default:
      return null;
  }
}

/**
 * A refused remove, in this app's words for the refusals the route names,
 * else the server's own sentence, else a plain line. `homeMachine` names the
 * machine Home lives on, for a hand-back still owed.
 */
export function removeRefusalMessage(
  code: string | undefined,
  serverMessage: string | null | undefined,
  t: Translate,
  homeMachine: string | null | undefined,
): string {
  switch (code) {
    case 'primary':
      return t(
        'computer.removeRefused.primary',
        'This is your primary computer. Make another computer primary first, and Home moves there.',
      );
    case 'only_computer':
      return t(
        'computer.removeRefused.onlyComputer',
        "This is your only computer, so it can't be removed. Add another computer first.",
      );
    case 'handback_owed':
      // Named by the machine Home is on; the server's own sentence where that is unknown.
      if (homeMachine) {
        return t(
          'computer.removeRefused.handbackOwed',
          "Files written on this computer while {{mac}} was away haven't been copied back into Home yet. Try again once {{mac}} is back.",
          { mac: homeMachine },
        );
      }
      break;
    case 'has_workspaces':
      // Only a workspace the confirmation did not name keeps it now.
      return t('computer.removeRefused.hasWorkspaces', 'A workspace not listed here is on it now. Check the list and try again.');
    case 'busy':
      return t('computer.removeRefused.busy', 'This computer is busy. Try again in a moment.');
  }
  return homeHeldMessage(code, t) || serverMessage || t('computer.removeFailed', "Couldn't remove this computer. Try again.");
}

/** Why a workspace could not move off a computer being removed, by the move's code. */
const MOVE_REASON_KEYS: Readonly<Record<string, string>> = {
  turn_active: 'computer.removeMove.reason.running',
  command_running: 'computer.removeMove.reason.running',
  busy: 'computer.removeMove.reason.busy',
  no_room: 'computer.removeMove.reason.noRoom',
  no_backup: 'computer.removeMove.reason.noBackup',
  source_unavailable: 'computer.removeMove.reason.sourceUnavailable',
  target_unreachable: 'computer.removeMove.reason.targetUnavailable',
  target_unavailable: 'computer.removeMove.reason.targetUnavailable',
  interrupted: 'computer.removeMove.reason.interrupted',
  cancelled: 'computer.removeMove.reason.cancelled',
  move_in_progress: 'computer.removeMove.reason.moveInProgress',
};

/** In this app's words where it has them, else the server's, which name the files a backup could not save. */
function moveReason(error: { code: string; message: string } | null | undefined, t: Translate): string | undefined {
  const key = error ? MOVE_REASON_KEYS[error.code] : undefined;
  return key ? t(key) : error?.message;
}

/** That a workspace could not move, so the computer stays, and why. */
export function notMovedMessage(
  workspace: string,
  name: string,
  error: { code: string; message: string } | null | undefined,
  t: Translate,
): string {
  return [
    t('computer.removeMove.stopped', {
      workspace,
      name,
      defaultValue: "{{workspace}} couldn't be moved, so {{name}} wasn't removed.",
    }),
    moveReason(error, t),
  ].filter(Boolean).join(' ');
}

/**
 * Why a removal that waited on moves off the computer did not happen;
 * null while it still waits. `home` is the computer Home is on now.
 */
export function removalEndedMessage(
  removal: ComputerRemoval,
  { name, home }: { name: string; home: string },
  t: Translate,
): string | null {
  switch (removal.state) {
    case 'workspaces_not_moved':
      return [
        notMovedMessage(removal.workspace_name ?? '', name, removal.error, t),
        removal.moved
          ? t('computer.removeMove.alreadyMoved', { count: removal.moved })
          : null,
      ].filter(Boolean).join(' ');
    case 'home_did_not_move':
      return homeHeldMessage(removal.error?.code, t) || removal.error?.message || t('computer.removeHome.failed', "Couldn't move Home, so nothing was removed. Try again.");
    case 'not_removed':
      return `${removal.moved
        ? t('computer.removeMove.movedNotRemoved', "Its workspaces moved, but {{name}} wasn't removed.", { name })
        : t('computer.removeHome.movedNotRemoved', "Home moved to {{home}}, but {{name}} wasn't removed.", { home, name })} ${removeRefusalMessage(removal.error?.code, removal.error?.message, t, home)}`;
    default:
      return null;
  }
}

/** The primary's name on `computers`, which is where Home is. */
export function primaryName(computers: readonly Computer[] | undefined): string {
  return computers?.find((c) => c.is_primary && c.status !== 'deleted')?.name ?? '';
}

/**
 * The removal the computer's row, read afresh, tells of: one under way, or one
 * that ended since `before`. Null when there is none, or it can't be read.
 */
async function removalSince(queryClient: QueryClient, computerId: string, before: ComputerRemoval | null | undefined): Promise<ComputerRemoval | null> {
  const list = await fetchComputerList(queryClient).catch(() => null);
  const removal = list?.computers.find((c) => c.computer_id === computerId)?.removal;
  return removal && (removal.move_id !== before?.move_id || isRemovalActive(removal)) ? removal : null;
}

/** What an optimistic edit puts back when the server refuses it. */
function snapshotComputerLists(queryClient: QueryClient) {
  return queryClient.getQueriesData<ComputersResponse | undefined>({ queryKey: queryKeys.computers.lists() });
}

function restoreComputerLists(queryClient: QueryClient, snapshot: ReturnType<typeof snapshotComputerLists> | undefined) {
  for (const [key, data] of snapshot ?? []) queryClient.setQueryData(key, data);
}

/** True while `mutation` is running for the machine `computerId`: one
 *  instance serves every machine a surface lists. */
export function pendingFor(mutation: { isPending: boolean; variables?: { computerId: string } }, computerId: string): boolean {
  return mutation.isPending && mutation.variables?.computerId === computerId;
}

/** Start and stop, for a surface that offers nothing else. */
function usePowerMutation() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  // Start is lazy: the 202 says 'starting' and the status stream reports the rest.
  return useMutation({
    mutationFn: ({ computerId, action }: { computerId: string; action: PowerAction }) =>
      action === 'start' ? startComputer(computerId, { lazy: true })
        : action === 'archive' ? archiveComputer(computerId) : stopComputer(computerId),
    onSuccess: (res, { action }) => {
      if (action === 'archive') toast({ title: t('computer.overview.state.archived') });
      // Reflecting the response status is what brings a transitional machine
      // into the fan-out's watch set, so the stream reports the rest.
      patchComputerStatusInCaches(queryClient, res.computer_id, res.status);
      void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.all });
      // The breakdown read before this action describes the old power state.
      invalidateMachineStorage(queryClient, res.computer_id);
    },
  });
}

/** Stop a computer to make room for what comes next, which waits for the
 *  stop and is not sent if it is refused. */
export function useStopFirst() {
  const { t } = useTranslation();
  const stop = usePowerMutation();
  const run = (computer: Pick<Computer, 'computer_id' | 'name'> | null, next: () => void) => {
    if (!computer) {
      // A stop refused earlier is not what this attempt has to say.
      stop.reset();
      next();
      return;
    }
    stop.mutate({ computerId: computer.computer_id, action: 'stop' }, {
      onSuccess: (res) => {
        // Said on its own: what comes next can still be refused, and this one stays stopped.
        // One that took up work meanwhile was let run on, which the refusal of what comes next says.
        if (res.status !== 'running') toast({ title: t('computers:computer.allowance.stopped', 'Stopped {{name}}', { name: computer.name }) });
        next();
      },
    });
  };
  return {
    stopping: stop.isPending,
    error: stop.error,
    forget: stop.reset,
    run,
    /** Send a size change, stopping `computer` only once its room is all that
     *  is missing: a change refused for a running turn would leave it stopped
     *  for nothing. The plan's refusal, a 429, comes after every other. */
    change: (
      computer: Pick<Computer, 'computer_id' | 'name'> | null,
      send: (onError: (err: unknown) => void) => void,
      onError: (err: unknown) => void,
    ) => {
      stop.reset();
      send((err) => {
        if (computer && apiErrorStatus(err) === 429) run(computer, () => send(onError));
        else onError(err);
      });
    },
  };
}

/** One machine's Start and Stop, busy only while its own call runs, with
 *  the last call's refusal for the surface to say. */
export function useMachinePower(computerId: string): {
  powerBusy: boolean;
  power: (action: PowerAction) => void;
  error: unknown;
} {
  const power = usePowerMutation();
  return {
    powerBusy: pendingFor(power, computerId),
    power: (action) => power.mutate({ computerId, action }),
    // The hook outlives a change of computer, as when the workspace moves.
    error: power.variables?.computerId === computerId ? power.error : null,
  };
}

export function useComputerActions() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const power = usePowerMutation();

  const rename = useMutation({
    mutationFn: ({ computerId, name }: { computerId: string; name: string }) => renameComputer(computerId, name),
    onMutate: ({ computerId, name }) => {
      const snapshot = snapshotComputerLists(queryClient);
      patchComputerRow(queryClient, computerId, { name });
      return { snapshot };
    },
    onError: (err, _vars, ctx) => {
      restoreComputerLists(queryClient, ctx?.snapshot);
      // A name another computer has is said beside the field it was typed in.
      if (nameTakenBy(err) !== null) return;
      toast({
        variant: 'destructive',
        title: t('computer.renameFailed', 'Could not rename computer'),
        description: entitlementErrorMessage(err, t),
      });
    },
    onSettled: () => invalidateMachine(queryClient),
  });

  // Settles as soon as the server accepts the change. The change itself runs
  // afterwards; the list polls while it does, and ComputersDialogHost reports
  // how it went.
  const spec = useMutation({
    mutationFn: ({ computerId, size, planChanged }: { computerId: string; size: ResourceTier | ComputerSize; planChanged?: boolean }) =>
      setComputerSpec(computerId, size, planChanged),
    onSuccess: async (row, { computerId }) => {
      // A list read that left before the request would land after this patch
      // and put the row back without its change, which also stops the poll.
      await queryClient.cancelQueries({ queryKey: queryKeys.computers.lists() });
      patchComputerRow(queryClient, computerId, row);
      if (row.spec_change?.state === 'in_progress') {
        // The accepted change already holds a slot of the tier it is going to,
        // and Claude Code refuses a computer moving below its minimum from now.
        void queryClient.invalidateQueries({ queryKey: queryKeys.workspaces.quota() });
        void queryClient.invalidateQueries({ queryKey: queryKeys.features.claudeCodeComputers() });
        void queryClient.invalidateQueries({ queryKey: queryKeys.features.claudeCodeSetup() });
        return;
      }
      // Already at that size: nothing was scheduled.
      toast({ title: t('workspace.specUpdated', 'Computer spec updated'), description: tierLabel(t, normalizeTier(row.resource_tier)) });
      invalidateMachine(queryClient);
      closeComputerSpec();
    },
    onError: () => invalidateMachine(queryClient),
  });

  // A 200 flipped the primary now. A 202 moves Home first and flips when that
  // move commits, so the move is seeded for the row to follow and watched, so
  // its ending is told wherever the user is by then. The name rides in the
  // variables for that toast. Backup turned on in the same request shows on
  // the row however the rest went, so the list re-reads either way; a refusal
  // can also mean the rows moved under the dialog (a spec change began, the
  // machine was removed).
  const makePrimary = useMutation({
    mutationFn: ({ computerId, fromBackup = false, turnOnBackup = false }: {
      computerId: string;
      name: string;
      fromBackup?: boolean;
      turnOnBackup?: boolean;
    }) => makeComputerPrimary(computerId, { fromBackup, turnOnBackup }),
    onSuccess: async (res, { name }) => {
      if (!res.move) return;
      await seedWorkspaceMove(queryClient, res.move);
      watchMove(res.move, name);
    },
    onSettled: () => invalidateMachine(queryClient),
  });

  // Always-on is no longer offered, so turning it off is all that is left.
  const turnOffAlwaysOn = useMutation({
    mutationFn: ({ computerId }: { computerId: string }) => setComputerAlwaysOn(computerId, false),
    onMutate: ({ computerId }) => {
      const snapshot = snapshotComputerLists(queryClient);
      patchComputerRow(queryClient, computerId, { is_always_on: false });
      return { snapshot };
    },
    onError: (err, _vars, ctx) => {
      restoreComputerLists(queryClient, ctx?.snapshot);
      toast({
        variant: 'destructive',
        title: t('workspace.alwaysOnFailed'),
        description: entitlementErrorMessage(err, t),
      });
    },
    onSettled: () => invalidateMachine(queryClient),
  });

  // The switch moves at once; a refusal puts it back and says why.
  const setFilesBackup = useMutation({
    mutationFn: ({ computerId, enabled }: { computerId: string; enabled: boolean }) =>
      setComputerFilesBackup(computerId, enabled),
    onMutate: ({ computerId, enabled }) => {
      const snapshot = snapshotComputerLists(queryClient);
      patchComputerRow(queryClient, computerId, { files_backup: enabled });
      return { snapshot };
    },
    onSuccess: (row) => {
      if (typeof row.files_backup === 'boolean') patchComputerRow(queryClient, row.computer_id, { files_backup: row.files_backup });
    },
    onError: (err, _vars, ctx) => {
      restoreComputerLists(queryClient, ctx?.snapshot);
      toast({
        variant: 'destructive',
        title: t('computer.filesBackup.failed', "Couldn't change file backup"),
        description: apiErrorReason(err, t) ?? undefined,
      });
    },
    onSettled: () => queryClient.invalidateQueries({ queryKey: queryKeys.computers.lists() }),
  });

  // The new row goes on the list straight away so the dialog can scroll to it;
  // the refetch then brings the server's count and status. A refusal can mean
  // the plan or the offered providers moved under the form, so both re-read.
  // Keyed, so turning remote control off can wait for a create in flight to
  // put its row on the list.
  const create = useMutation({
    mutationKey: CREATE_COMPUTER_MUTATION_KEY,
    mutationFn: (body: ComputerCreate) => createComputer(body),
    onSuccess: (row) => {
      addComputerRow(queryClient, row);
      invalidateMachine(queryClient);
    },
    onError: () => {
      invalidateMachine(queryClient);
      void queryClient.invalidateQueries({ queryKey: queryKeys.computers.providers() });
    },
  });

  // The row leaves every list at once, so nothing goes on offering a machine
  // that is gone; the refetch then confirms it with the server's list. The
  // name rides in the variables because the row is gone by the time it is read,
  // and so does the host key of an SSH computer: when it was this Mac, remote
  // control turns off with it here, where a dialog closing mid-removal cannot
  // drop it. The workspaces it deleted first leave with it, and only those: one
  // moved off it meanwhile still exists. An older backend does not say which,
  // and there every one named went.
  //
  // One that moves workspaces or Home off first is only accepted by its
  // request, and is followed here until it ends. All on the hook, not on
  // `mutate`, so it still settles once the dialog is gone: a removal that did
  // not happen is told by the dialog showing it, or else by a toast.
  const remove = useMutation({
    mutationFn: async ({ computerId, removeKey, workspaceIds, deleteFiles, homeTo, move, stopRunning }: RemoveComputerVariables): Promise<RemoveOutcome> => {
      clearComputerRemoval(queryClient, computerId);
      const before = cachedComputer(queryClient, computerId)?.removal;
      let res: ComputerRemoveResponse;
      let accepted: ComputerRemoval | null;
      try {
        res = await deleteComputer(computerId, { removeKey, deleteWorkspaces: workspaceIds, deleteFiles, homeTo, move, stopRunning });
        accepted = res.move_id ? { state: move ? 'moving_workspaces' : 'waiting_for_home', move_id: res.move_id, error: null } : null;
      } catch (err) {
        // Only the answer may have been lost, which the computer's row tells.
        accepted = isClientError(err) ? null : await removalSince(queryClient, computerId, before);
        if (!accepted) throw err;
        res = { key: null, files: null, token: null, move_id: accepted.move_id };
      }
      const removed = { ...res, workspaces_deleted: res.workspaces_deleted ?? [...workspaceIds], kept: null };
      if (!accepted) return removed;
      const removal = await followRemoval(queryClient, computerId, accepted);
      if (removal.state === 'removed') {
        // What it left behind, as a removal answering at once would have said.
        return { ...removed, ...removal.removed, workspaces_deleted: removal.removed?.workspaces_deleted ?? [...workspaceIds] };
      }
      const list = await fetchComputerList(queryClient).catch(() => cachedComputerList(queryClient));
      // Only the removal itself was refused, so Home is where it was sent, which an older list doesn't say.
      const home = (removal.state === 'not_removed' && cachedComputer(queryClient, homeTo)?.name) || primaryName(list?.computers);
      return { ...removed, workspaces_deleted: [], kept: { removal, home } };
    },
    onSuccess: (res, { computerId, name, fingerprint, workspaceIds, move, folder }) => {
      if (res.kept) {
        // Some of the workspaces named may have gone before a refusal.
        if (workspaceIds.length || move) invalidateWorkspaceMembership(queryClient);
        invalidateMachine(queryClient);
        const { removal, home } = res.kept;
        const message = removalEndedMessage(removal, { name, home }, t);
        if (message && !isMoveShown(computerId)) {
          toast({
            variant: 'destructive',
            title: t('computer.removeFailedNamed', "Couldn't remove {{name}}", { name }),
            description: message,
          });
        }
        return;
      }
      removeComputerRow(queryClient, computerId);
      queryClient.removeQueries({ queryKey: queryKeys.computers.storage(computerId) });
      for (const id of res.workspaces_deleted) forgetDeletedWorkspace(queryClient, id);
      if (workspaceIds.length || move) invalidateWorkspaceMembership(queryClient);
      invalidateMachine(queryClient);
      if (fingerprint) void releaseRemoteControl(queryClient, { onlyFor: fingerprint });
      // A key, files or a token left behind are the user's to remove, and the
      // fingerprint and the token's path are something to copy, so those stay
      // until closed. Still the plain variant: the removal itself succeeded.
      const tokenNote = tokenRemovalNote(res.token, t);
      const stays = res.key?.outcome === 'skipped' || res.key?.outcome === 'unreached'
        || (!!res.files && res.files.outcome !== 'deleted') || !!tokenNote;
      const description = [filesRemovalNote(res.files, folder, t), keyRemovalNote(res.key, t), tokenNote]
        .filter(Boolean).join(' ');
      toast({
        title: t('computer.removed', '{{name}} removed', { name }),
        description: description || undefined,
        ...(stays ? { duration: Infinity } : {}),
      });
    },
    // A refusal can mean the row moved under the dialog (a workspace landed,
    // a start began), so the list re-reads to show why. One that came once
    // some named workspaces were deleted says which, and those are forgotten.
    // One whose answer was lost, or that was lost sight of, may be going on all
    // the same: the row says whether it is, with nothing read here to hide it.
    onError: (err, { computerId, workspaceIds }) => {
      forgetRemoval(queryClient, computerId);
      invalidateMachine(queryClient);
      for (const id of deletedBeforeRefusal(err)) forgetDeletedWorkspace(queryClient, id);
      if (workspaceIds.length) invalidateWorkspaceMembership(queryClient);
    },
  });

  // Accepted, the start runs in the background like a lazy one: the 202's
  // 'starting' arms the status stream, and the failure that sent the user
  // here is gone from the row, which the server cleared too.
  const settleRestart = (computerId: string, status: string, patch: Partial<Computer> = {}) => {
    patchComputerRow(queryClient, computerId, { ...patch, start_failure: null });
    patchComputerStatusInCaches(queryClient, computerId, status);
    invalidateMachine(queryClient);
    invalidateMachineStorage(queryClient, computerId);
  };

  // A new folder moves every workspace's folder with it, so the workspace
  // rows re-read along with the machine's.
  const reinstall = useMutation({
    mutationFn: ({ computerId, body }: { computerId: string; body: ComputerReinstall }) =>
      reinstallComputer(computerId, body),
    onSuccess: async (res, { computerId }) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.computers.lists() });
      settleRestart(res.computer_id || computerId, res.status);
    },
    onError: () => invalidateMachine(queryClient),
  });

  // The row takes the new host key before anything else reads it: this Mac
  // is told apart by that key, and remote control turns itself off once no
  // row names the helper's. Keyed, so that check waits for this to land.
  const reconnect = useMutation({
    mutationKey: RECONNECT_COMPUTER_MUTATION_KEY,
    mutationFn: ({ computerId, ssh }: ReconnectComputerVariables) => reconnectComputer(computerId, ssh),
    onSuccess: async (res, vars) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.computers.lists() });
      queryClient.setQueriesData<ComputersResponse | undefined>(
        { queryKey: queryKeys.computers.lists() },
        (prev) => !prev?.computers ? prev : {
          ...prev,
          computers: prev.computers.map((c) =>
            c.computer_id === vars.computerId ? { ...c, ssh: reconnectedSsh(c, vars) } : c),
        },
      );
      settleRestart(res.computer_id || vars.computerId, res.status);
    },
    onError: () => invalidateMachine(queryClient),
  });

  // Settles with the request, so the field it came from can show a refusal.
  const renameComputerTo = useCallback(
    async (computerId: string, name: string): Promise<void> => {
      await rename.mutateAsync({ computerId, name });
    },
    [rename],
  );

  return {
    power,
    rename,
    renameComputerTo,
    spec,
    makePrimary,
    turnOffAlwaysOn,
    setFilesBackup,
    create,
    remove,
    reinstall,
    reconnect,
  };
}

/** The workspaces a refused removal had already deleted, which it names. */
export function deletedBeforeRefusal(err: unknown): string[] {
  const ids = apiErrorObject(err)?.workspaces_deleted;
  return Array.isArray(ids) ? ids.filter((id): id is string => typeof id === 'string') : [];
}
