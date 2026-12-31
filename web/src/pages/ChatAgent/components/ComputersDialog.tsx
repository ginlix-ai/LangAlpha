/** Shared computer actions and confirmations for the Settings page and the
 * dialog accessed from chat. Only the dialog needs the rail and backdrop. */
import { Suspense, useEffect, useId, useState } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { AnimatePresence } from '@/lib/framer';

import { SwapCell } from '@/components/ui/crossfade';
import { ModalShell } from '@/components/ui/ModalShell';
import { Loader } from '@/components/ui/loader';
import { useAllWorkspaces } from '@/hooks/useAllWorkspaces';
import { useWorkspaceCapabilities } from '@/hooks/useSharedWorkspaces';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { workspaceDetailQuery } from '../utils/workspaceQueries';
import { Button } from '@/components/ui/button';
import { useHomeWorkspaceId } from '@/hooks/useHomeWorkspace';
import { CLAUDE_CODE_CONNECTION } from '@/lib/claudeCode';
import { lazyWithMotion } from '@/lib/lazyWithMotion';
import { DURATION } from '@/lib/motion';
import { MountOnceOpen } from '@/components/MountOnceOpen';
import type { Computer, ComputerCreate, ComputerReinstall, ComputerRemoval, WorkspaceMove } from '@/types/api';
import type { HomePlacement } from '../utils/api';

import { useComputerProviders, useComputers } from '../hooks/useComputers';
import { useHomePlacement } from '../hooks/useHomePlacement';
import { useReleaseRefusedRemoteControl, useThisMac, useThisMacAvailability } from '../hooks/useRemoteControl';
import { openComputerSpec, type ComputersPanelView, type ComputersReturn } from '../hooks/computerPanelStore';
import {
  deletedBeforeRefusal,
  pendingFor,
  notMovedMessage,
  primaryName,
  removalEndedMessage,
  removeRefusalMessage,
  runningOnComputer,
  useComputerActions,
  useStopFirst,
  type ReconnectComputerVariables,
  type RemoveComputerVariables,
} from '../hooks/useComputerActions';
import { forgetEndedRemoval, isRemovalActive, useComputerRemoval } from '../hooks/useComputerRemoval';
import { useTierQuota } from '../hooks/useTierQuota';
import { isMoveActive, useShowMove, useWorkspaceMove } from '../hooks/useWorkspaceMove';
import { createRefusalMessage } from './addComputer';
import ComputerCard from './ComputerCard';
import ComputerDetails from './ComputerDetails';
import { ComputerRail, type RailStart } from './computerRail';
import type { MachineActions } from './computerParts';
import './computerCards.css';
import FilesBackupOffDialog from './FilesBackupOffDialog';
import KeepAwakeDialog from './KeepAwakeDialog';
import RemoveComputerDialog, { type RemoveChoices } from './RemoveComputerDialog';
import ReinstallDialog from './ReinstallDialog';
import MakePrimaryDialog, { type MakePrimaryChoice } from './MakePrimaryDialog';
import { ClaudeCodeTokenModal, RemoveClaudeCodeTokenDialog } from '@/components/modelAccess/ClaudeCodeToken';
import { computerTokenTarget, type SheetAction } from '@/components/modelAccess/tokenTarget';
import { PlanUpgradeHint } from './planUpgradeHint';
import {
  isProviderLocked,
  newComputerNote,
  providerHoldsOurKey,
  providerIsOwnMachine,
  providerKeepsFilesOnRemove,
  rowsShowProvider,
  THIS_MAC_OPTION,
} from './providerUi';
import { useProviderGate } from '../hooks/useProviderGate';
import { apiErrorObject, apiErrorReason, apiErrorStatus } from '../utils/api';
import { denialMessage } from '../utils/denialMessage';
import { folderMarkedOwner } from '../utils/sshLimit';
import { computerNameTakenMessage } from '../utils/computerName';
import { liveComputers, ownConnection, ownMachineOffline, takesWorkspaces } from '../utils/computerStatus';
import { withCopy } from '@/i18n';

import type { MoveWorkspaceTarget } from './MoveWorkspaceDialog';

type Translate = ReturnType<typeof useTranslation>['t'];

// Off the chat page's first load, since it carries the SSH setup. Preloadable,
// so the panel fetches it as it opens and New computer renders at once rather
// than suspending on its first open.
const CreateComputerDialog = lazyWithMotion(withCopy(() => import('./CreateComputerDialog'), ['plugins']));
// Off it for the same reason: it pairs a machine as New computer does.
const ReconnectDialog = lazyWithMotion(() => import('./ReconnectDialog'));
const MoveWorkspaceDialog = lazyWithMotion(() => import('./MoveWorkspaceDialog'));
// It holds the New computer form, whose copy it needs.
const MoveComputerDialog = lazyWithMotion(withCopy(() => import('./MoveComputerDialog'), ['plugins']));

interface ComputersDialogProps {
  /** What it is open onto, null while closed. */
  panel: ComputersPanelView | null;
  /** Which opening this is: a new one while it shows starts it afresh. */
  opening?: number;
  onClose: () => void;
  /** A dialog the host opened over this one (Change spec) is showing. */
  covered?: boolean;
  /** The workspace the page behind is showing, left for the gallery if a removal deletes it. */
  currentWorkspaceId?: string | null;
  /** Opened over a sheet that steps back for it, which already dims the page. */
  stacked?: boolean;
}

/**
 * Mounts the panel once per opening, so each one starts from what it was
 * opened onto: every view, confirmation and request of the last is gone.
 */
function ComputersDialog({ panel, opening = 0, ...rest }: ComputersDialogProps) {
  return <AnimatePresence>{panel && <ComputersPanel key={opening} opened={panel} {...rest} />}</AnimatePresence>;
}

/**
 * The New computer form: opened from the rail, or the opening's destination,
 * which has to wait until the plan is known to leave room for it. Either
 * shows once what lays the form out is known.
 */
type CreateForm = 'closed' | 'fromRail' | 'awaitingRoom' | 'destination';

/** A machine's Claude Code token dialog: the sheet, for what it does, or the removal. */
type ClaudeCodeDialog = { computerId: string; action: SheetAction | 'remove' };

export function ComputerSettings({ computerId, onClose }: { computerId: string; onClose: () => void }) {
  return <ComputersPanel inline opened={{ view: 'details', computerId, returnTo: 'settings' }} onClose={onClose} />;
}

function ComputersPanel({
  inline = false,
  opened,
  onClose,
  covered = false,
  currentWorkspaceId = null,
  stacked = false,
}: Omit<ComputersDialogProps, 'panel' | 'opening'> & { opened: ComputersPanelView; inline?: boolean }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const titleId = useId();
  const capNoteId = useId();
  const [createForm, setCreateForm] = useState<CreateForm>(opened.view === 'create' ? 'awaitingRoom' : 'closed');
  // A direct opening closes back onto the caller without visiting the rail.
  const returnTo = opened.returnTo ?? null;
  const workspace = typeof returnTo === 'object' ? returnTo : null;
  // The machine whose details have taken the rail's place.
  const [detailId, setDetailId] = useState<string | null>(opened.view === 'details' ? opened.computerId : null);
  // The setting the opening's details land on, used once: opening a machine
  // from the list later starts on the way back, as any plain open does.
  const [landsOn, setLandsOn] = useState(opened.view === 'details' ? opened.focus : undefined);
  // Where the rail starts each time it mounts: the card it was opened onto,
  // or the one whose details it comes back from, with focus on its Details.
  const [railStart, setRailStart] = useState<RailStart>({
    id: opened.view === 'create' ? null : opened.computerId ?? null,
    index: 0,
    focus: opened.view === 'details',
    visit: 0,
  });
  // The machine this panel just created, brought to the middle of the rail
  // until the rail is left.
  const [arrivingId, setArrivingId] = useState<string | null>(null);
  const [target, setTarget] = useState<{
    action: 'remove' | 'primary' | 'backupOff' | 'keepAwake' | 'reinstall' | 'reconnect' | 'move' | 'moveBack';
    id: string;
  } | null>(opened.view === 'details' && (opened.reconnect || opened.move)
    ? { action: opened.move ? 'move' : 'reconnect', id: opened.computerId } : null);
  const [movingWorkspace, setMovingWorkspace] = useState<MoveWorkspaceTarget | null>(null);
  // The machine whose Claude Code token a sheet adds or replaces, or a
  // confirmation removes.
  const [claudeCodeDialog, setClaudeCodeDialog] = useState<ClaudeCodeDialog | null>(null);
  // The source the Add dialog opens on when a reconnect sends the user there.
  const [createPick, setCreatePick] = useState<string | null>(null);

  const { data, isLoading, isError, refetch: refetchComputers } = useComputers();
  const binding = useQuery({
    ...workspaceDetailQuery(workspace?.workspaceId ?? ''),
    enabled: !!workspace,
    staleTime: 0,
    retry: false,
  });
  const { machineSettings } = useWorkspaceCapabilities(workspace?.workspaceId);
  const moved = !!workspace && (!machineSettings || (binding.isSuccess && binding.data.computer_id !== detailId));
  useEffect(() => {
    if (moved) onClose();
  }, [moved, onClose]);
  const computers = data?.computers ?? [];
  // Read off the live list, so a row that leaves it (removed elsewhere, or by
  // this dialog) closes its confirmation rather than leaving a stale copy.
  const find = (id: string | null) => (id ? computers.find((c) => c.computer_id === id) ?? null : null);
  const detail = find(detailId);
  // The machine whose details a list page opened is not on the list. The page
  // can be ahead of it (Claude Code's view polls its own rows), so the list is
  // read once more; still missing (removed here or elsewhere), there is no
  // rail to fall back to, so the panel goes.
  const missingTarget = !!returnTo && detailId !== null && !detail;
  const detailMissing = missingTarget && !isLoading && !isError;
  useEffect(() => {
    if (!detailMissing) return;
    let current = true;
    void refetchComputers().then((result) => {
      if (current && result.isSuccess && !result.data?.computers.some((c) => c.computer_id === detailId)) onClose();
    });
    return () => {
      current = false;
    };
  }, [detailMissing, detailId, refetchComputers, onClose]);
  const removeTarget = find(target?.action === 'remove' ? target.id : null);
  const primaryTarget = find(target?.action === 'primary' ? target.id : null);
  const backupOffTarget = find(target?.action === 'backupOff' ? target.id : null);
  const keepAwakeTarget = find(target?.action === 'keepAwake' ? target.id : null);
  const reinstallTarget = find(target?.action === 'reinstall' ? target.id : null);
  const reconnectTarget = find(target?.action === 'reconnect' ? target.id : null);
  const moveTarget = find(target?.action === 'move' || target?.action === 'moveBack' ? target.id : null);
  const claudeCodeComputer = find(claudeCodeDialog?.computerId ?? null);
  const claudeCodeTarget = claudeCodeComputer && computerTokenTarget(claudeCodeComputer);
  const { data: providerData, isLoading: providersLoading } = useComputerProviders({ enabled: true });
  const showProvider = rowsShowProvider(providerData?.providers, computers);
  const { data: quota, isLoading: quotaLoading } = useTierQuota({ enabled: true });
  // At the plan's computer cap only a machine the user brings can still be
  // added. With none of those open there is nothing for the form to offer,
  // so the button holds and says why rather than opening onto a dead end.
  // Waits for the providers: until then which ones are open is unknown.
  const gate = useProviderGate(quota);
  const createHeld = gate.atCap && !!providerData && !providerData.providers.some((p) => !isProviderLocked(p, gate));
  // The form lays its cards out by the providers, the plan and whether this
  // Mac is one, so it opens once all three are known: opened before the
  // desktop app answers, it would enter on three cards and reflow to four.
  const { settled: thisMacKnown } = useThisMacAvailability({ enabled: true });
  // Its code too, fetched as the panel opens, or it would suspend to nothing
  // in the list's place. A failed preload is not kept: the form's own mount
  // imports it again, as the next opening does.
  const [formLoaded, setFormLoaded] = useState(false);
  useEffect(() => {
    void CreateComputerDialog.preload().then(() => setFormLoaded(true));
  }, []);
  const createReady = formLoaded && !providersLoading && !quotaLoading && thisMacKnown;
  // Either way in, the form waits until it can show and is known not to be
  // held, the list covered meanwhile; held, the list shows instead, where the
  // held button says why. A click from the rail can land before the plan is
  // known, so it is checked again here.
  if (createReady && (createForm === 'awaitingRoom' || (createForm === 'fromRail' && createHeld))) {
    setCreateForm(createHeld ? 'closed' : 'destination');
  }
  const createOpen = (createForm === 'fromRail' && createReady) || createForm === 'destination';

  const {
    power,
    renameComputerTo,
    turnOffAlwaysOn,
    setFilesBackup,
    create,
    remove,
    makePrimary,
    reinstall,
    reconnect,
  } = useComputerActions();
  const room = useStopFirst();
  const queryClient = useQueryClient();
  // In the desktop app, the row whose host key is this Mac's helper is this Mac.
  const thisMac = useThisMac({ enabled: true });
  useReleaseRefusedRemoteControl(thisMac.status);
  // Home moves with the primary, so a make-primary that has to move it runs
  // as Home's move: read here so it shows on its row, after a reopen too.
  const homeId = useHomeWorkspaceId() ?? makePrimary.data?.move?.workspace_id;
  const { data: homeMove } = useWorkspaceMove(homeId, { enabled: true });
  const homeMoving = isMoveActive(homeMove) ? homeMove : null;
  // Where Home stands, for what making a computer primary does to it.
  const { data: placement } = useHomePlacement();
  // A refused start relays the quota service's own sentence (denialMessage).
  const error = power.error ? denialMessage(power.error, t) : null;
  // A taken name is said under the name field; anything else under the form.
  const createNameError = create.error ? computerNameTakenMessage(create.error, t) : null;
  const createError = create.error && !createNameError
    ? createRefusalMessage(create.error, t, create.variables?.resource_tier)
    : null;
  // A removal that moves something off first is read from the server: one this
  // panel sent, or one from before it opened. Accepted, it goes on by itself
  // and no longer needs the dialog open.
  const requesting = !!removeTarget && pendingFor(remove, removeTarget.computer_id);
  const lastRemoval = removeTarget?.removal;
  const { data: listed, isPending: listing } = useAllWorkspaces({ enabled: lastRemoval?.state === 'workspaces_not_moved' });
  const stillThere = !listing && (!listed || listed.workspaces.some(
    (w) => w.workspace_id === lastRemoval?.workspace_id && w.computer_id === removeTarget?.computer_id,
  ));
  const removal = useComputerRemoval(removeTarget?.computer_id ?? null, removalToTell(lastRemoval, homeMove, stillThere));
  const removing = isRemovalActive(removal) ? removal : null;
  // Under way after all, so only the request's answer was lost: how the
  // removal ends is what there is to tell.
  const answerLost = !!removing && !!remove.error;
  const { reset: forgetAnswer } = remove;
  useEffect(() => {
    if (answerLost) forgetAnswer();
  }, [answerLost, forgetAnswer]);
  // Shown here, so no toast tells how it ended too.
  useShowMove(requesting ? removeTarget.computer_id : null);
  const removeError = remove.error && !answerLost
    ? removeErrorMessage(remove.error, t, placement, removeTarget?.name ?? '')
    : removal && removeTarget && removalEndedMessage(removal, { name: removeTarget.name, home: primaryName(computers) }, t);
  const removeOnlyComputer = apiErrorStatus(remove.error) === 409 && apiErrorObject(remove.error)?.code === 'only_computer';
  // A primary the user brought takes Home with it: these are where Home can
  // go instead. The rest of a hosted primary's removal is never offered.
  const homeTargets = removeTarget?.is_primary && providerIsOwnMachine(removeTarget.kind)
    ? liveComputers(computers).filter((c) => c.computer_id !== removeTarget.computer_id)
    : null;
  // A machine that can't be reached can't hand its files over, so Home comes
  // from its last backup. Home's placement says so as of its last read; the
  // row's status is only as fresh as the list.
  const homeFromBackup = !!removeTarget && (
    placement?.computer_id === removeTarget.computer_id ? placement.unreachable : ownMachineOffline(removeTarget)
  );

  const actionsFor = (computer: Computer): MachineActions => {
    const computerId = computer.computer_id;
    return {
      powerBusy: pendingFor(power, computerId),
      power: (action) => power.mutate({ computerId, action }),
      rename: (name) => renameComputerTo(computerId, name),
      changeSpec: () => openComputerSpec(computerId),
      alwaysOnBusy: pendingFor(turnOffAlwaysOn, computerId),
      turnOffAlwaysOn: () => {
        if (!turnOffAlwaysOn.isPending) turnOffAlwaysOn.mutate({ computerId });
      },
      filesBackupBusy: pendingFor(setFilesBackup, computerId),
      // On is safe to take at once; off asks first, since a folder lost after
      // it could only come back as it was then.
      setFilesBackup: (enabled) => {
        if (enabled) setFilesBackup.mutate({ computerId, enabled });
        else setTarget({ action: 'backupOff', id: computerId });
      },
      remove: () => {
        // One still going keeps its request, which tells how it ends.
        if (!pendingFor(remove, computerId)) remove.reset();
        forgetEndedRemoval(queryClient, computerId);
        setTarget({ action: 'remove', id: computerId });
      },
      reinstall: () => {
        reinstall.reset();
        setTarget({ action: 'reinstall', id: computerId });
      },
      // A machine that paired with another account has lost its connection,
      // which the server reads as disconnected, so the dialog opens at once.
      reconnect: () => {
        reconnect.reset();
        setTarget({ action: 'reconnect', id: computerId });
      },
      move: (back = false) => setTarget({ action: back ? 'moveBack' : 'move', id: computerId }),
      moveWorkspace: setMovingWorkspace,
      movingHome: homeMoving?.target_computer_id === computerId,
      // One move at a time per user, and Home's is the one this button starts.
      makePrimaryHeld: !!homeMoving || makePrimary.isPending,
      makePrimary: () => {
        makePrimary.reset();
        setTarget({ action: 'primary', id: computerId });
      },
      claudeCodeToken: (action) => setClaudeCodeDialog({ computerId, action }),
      removeClaudeCodeToken: () => setClaudeCodeDialog({ computerId, action: 'remove' }),
    };
  };

  // Leaving the rail ends an arrival, so coming back never draws it again.
  const openDetails = (computer: Computer) => {
    setRailStart((last) => ({ id: computer.computer_id, index: 0, focus: true, visit: last.visit + 1 }));
    setArrivingId(null);
    setLandsOn(undefined);
    setDetailId(computer.computer_id);
  };

  const openCreate = () => {
    create.reset();
    room.forget();
    setCreateForm('fromRail');
  };

  const submitCreate = (body: ComputerCreate, stopFirst: Computer | null) => room.run(stopFirst, () => {
    create.mutate(body, {
      onSuccess: (row) => {
        // This Mac, just paired: asked once whether it stays awake.
        const asks = ownConnection(row)?.keepAwake === 'unasked';
        if (asks) setTarget({ action: 'keepAwake', id: row.computer_id });
        // The place it returns to shows the new machine, preparing, as its
        // own row; a question still to ask keeps the panel until it is answered.
        if (returnTo) {
          if (!asks) onClose();
          else setCreateForm('closed');
          return;
        }
        setCreateForm('closed');
        setArrivingId(row.computer_id);
      },
    });
  });

  // The computers a workspace could move to instead of going with this one.
  const moveTargets = removeTarget
    ? liveComputers(computers).filter((c) => c.computer_id !== removeTarget.computer_id && takesWorkspaces(c) && !ownMachineOffline(c))
    : [];

  // On a primary, `homeTo` names where Home goes first; the server removes
  // the computer once Home is there, and the removal follows that here.
  const confirmRemove = ({ removeKey, workspaceIds, deleteFiles, homeTo, move, stopRunning }: RemoveChoices) => {
    if (!removeTarget || remove.isPending) return;
    const vars: RemoveComputerVariables = {
      computerId: removeTarget.computer_id,
      name: removeTarget.name,
      removeKey,
      workspaceIds,
      move: move ?? undefined,
      deleteFiles,
      folder: removeTarget.root_dir,
      fingerprint: removeTarget.ssh?.fingerprint,
      homeTo: homeTo ?? undefined,
      stopRunning: stopRunning || undefined,
    };
    // Out of its details as it goes, the rail comes back with the card after
    // it in the middle.
    const index = computers.indexOf(removeTarget);
    setRailStart((last) => ({ id: null, index, focus: true, visit: last.visit + 1 }));
    remove.mutate(vars, {
      onSuccess: ({ workspaces_deleted: deleted, kept }) => {
        // Kept, the row's removal says why, here.
        if (kept) return;
        // Closed meanwhile, the dialog may be open for something else by now.
        setTarget((open) => (open?.action === 'remove' && open.id === vars.computerId ? null : open));
        if (currentWorkspaceId && deleted.includes(currentWorkspaceId)) navigate('/chat');
      },
      onError: (err) => {
        if (currentWorkspaceId && deletedBeforeRefusal(err).includes(currentWorkspaceId)) navigate('/chat');
      },
    });
  };

  // Each closes once its request is accepted: the row then says 'starting',
  // and for a reconnect it already names the machine's new host key, which
  // remote control on this Mac is kept on for.
  const submitReinstall = (body: ComputerReinstall) => {
    if (!reinstallTarget || reinstall.isPending) return;
    reinstall.mutate(
      { computerId: reinstallTarget.computer_id, body },
      { onSuccess: () => setTarget(null) },
    );
  };

  const submitReconnect = (vars: Omit<ReconnectComputerVariables, 'computerId'>) => {
    if (!reconnectTarget || reconnect.isPending) return;
    reconnect.mutate(
      { computerId: reconnectTarget.computer_id, ...vars },
      { onSuccess: () => setTarget(null) },
    );
  };

  // In the desktop app, another computer that is this Mac: its helper is
  // that computer's, so pairing it to this one would break that one.
  const thisMacIsOther = (computer: Computer) =>
    computers.find((c) => c.computer_id !== computer.computer_id && c.status !== 'deleted' && thisMac.of(c))?.name ?? null;

  const confirmFilesBackupOff = () => {
    if (backupOffTarget) setFilesBackup.mutate({ computerId: backupOffTarget.computer_id, enabled: false });
    setTarget(null);
  };

  // Backup goes on first where it was off, in the same request.
  const confirmMakePrimary = ({ turnOnBackup, fromBackup }: MakePrimaryChoice) => {
    if (!primaryTarget || makePrimary.isPending) return;
    const { computer_id: computerId, name } = primaryTarget;
    makePrimary.mutate({ computerId, name, fromBackup, turnOnBackup }, { onSuccess: () => setTarget(null) });
  };

  const content = (
    <>
      {(isError && (!data || missingTarget)) || (workspace && binding.isError) ? (
        <div role="alert" className="flex items-center justify-center gap-3 py-6 text-sm">
          {t('computer.options.computerFailed')}
          <Button variant="outline" size="sm" onClick={() => {
            void refetchComputers();
            if (workspace) void binding.refetch();
          }}>{t('computers:computer.page.retryBrowser')}</Button>
        </div>
      ) : isLoading || moved || (workspace && !binding.isFetchedAfterMount) ? (
        <div className="flex items-center gap-2 py-6 justify-center" style={{ color: 'var(--color-text-tertiary)' }}>
          <Loader size={14} style={{ color: 'var(--color-accent-primary)' }} />
          <span className="text-sm">{t('computers:computer.loading', 'Loading computers')}</span>
        </div>
      ) : (
        <SwapCell swapKey={detail ? `details:${detail.computer_id}` : `rail:${railStart.visit}`} as="div" enterDuration={DURATION.enter} sizeToIncoming>
          {detail ? (
            <ComputerDetails
              computer={detail}
              index={inline ? undefined : computers.indexOf(detail) + 1}
              total={computers.length}
              onBack={returnTo ? onClose : () => setDetailId(null)}
              backLabel={!inline && returnTo ? returnLabel(t, returnTo) : undefined}
              workspaceId={workspace?.workspaceId}
              thisMac={thisMac.of(detail)}
              showProvider={showProvider}
              actions={actionsFor(detail)}
              focus={landsOn}
            />
          ) : returnTo ? null : (
            <ComputerRail
              computers={computers}
              start={railStart}
              arrivingId={arrivingId}
              card={(computer, place) => (
                <ComputerCard
                  computer={computer}
                  place={place}
                  thisMac={thisMac.of(computer)}
                  showProvider={showProvider}
                  actions={actionsFor(computer)}
                  onOpenDetails={() => openDetails(computer)}
                />
              )}
              onCreate={openCreate}
              newNote={newComputerNote(t, providerData?.providers)}
              held={createHeld}
              heldNoteId={capNoteId}
            />
          )}
        </SwapCell>
      )}

      {!detail && createHeld && (
        <div className="flex flex-col gap-1">
          <p id={capNoteId} className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
            {t('computers:computer.capReached', 'You have as many computers as your plan allows. Remove one to add another.')}
          </p>
          <PlanUpgradeHint
            lead={t('computers:computer.capPlanLimited', 'Need more computers than your plan includes?')}
            testId="computers-cap-plan-cta"
          />
        </div>
      )}

      {error && (
        <p className="text-sm" role="alert" style={{ color: 'var(--color-icon-danger)' }}>
          {error}
        </p>
      )}
    </>
  );

  return (
    <>
      {inline ? content : (
        <ModalShell
          labelId={titleId}
          title={workspace ? t('chatView:chat.computerSettings') : t('computers:computer.computers', 'Computers')}
          subtitle={!returnTo && !detail && t('computers:computer.computersDesc', 'Your workspaces are folders on these machines. Starting or stopping one affects every workspace it holds.')}
          onClose={onClose}
          width="wide"
          density="form"
          // The details change height as a machine changes state; held from the
          // top, the panel grows and shrinks below its header rather than
          // sliding up and down to stay centred.
          anchor="top"
          stacked={stacked}
          covered={
            covered ||
            createForm !== 'closed' ||
            !!removeTarget ||
            !!primaryTarget ||
            !!backupOffTarget ||
            !!keepAwakeTarget ||
            !!reinstallTarget ||
            !!reconnectTarget ||
            !!moveTarget ||
            !!movingWorkspace ||
            !!claudeCodeComputer
          }
        >
          {content}
        </ModalShell>
      )}
      {/* Each leaves with the panel, as well as on its own. */}
      <AnimatePresence propagate>
        {createOpen && (
          <Suspense fallback={null}>
            <CreateComputerDialog
              onClose={() => {
                if (create.isPending || room.stopping) return;
                // Opened onto the form, leaving it leaves the panel.
                if (createForm === 'destination') onClose();
                else setCreateForm('closed');
                setCreatePick(null);
              }}
              onSubmit={submitCreate}
              initialPick={
                createPick
                ?? (opened.view === 'create' && opened.pick === 'thisMac' && createForm === 'destination' ? THIS_MAC_OPTION : null)
              }
              busy={create.isPending || room.stopping}
              error={room.error ? denialMessage(room.error, t) : createError}
              nameError={createNameError}
              // A refused name stands until it is edited.
              onNameEdit={createNameError ? () => create.reset() : undefined}
              takeOver={folderMarkedOwner(create.error)}
            />
          </Suspense>
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {removeTarget && (
          <RemoveComputerDialog
            computerId={removeTarget.computer_id}
            name={removeTarget.name}
            workspaceCount={removeTarget.workspace_count ?? 0}
            filesKeptIn={providerKeepsFilesOnRemove(removeTarget.kind) ? removeTarget.root_dir : null}
            // A helper keeps our key in its own folder, never in authorized_keys.
            holdsOurKey={providerHoldsOurKey(removeTarget.kind) && !removeTarget.ssh?.helper}
            turnsOffRemoteControl={thisMac.of(removeTarget) !== null}
            homeTargets={homeTargets}
            homeFromBackup={homeFromBackup}
            homeFilesLeft={
              placement?.left_on_stand_in?.computer_id === removeTarget.computer_id
                ? { ...placement.left_on_stand_in, homeComputer: placement.computer_name }
                : null
            }
            moveTargets={moveTargets}
            moving={removing}
            onAddComputer={() => {
              setTarget(null);
              openCreate();
            }}
            onClose={() => { if (removing || !requesting) setTarget(null); }}
            onConfirm={confirmRemove}
            busy={requesting || !!removing}
            error={removeError}
            onlyComputer={removeOnlyComputer}
            running={runningOnComputer(remove.error)}
          />
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {reinstallTarget && (
          <ReinstallDialog
            computer={reinstallTarget}
            onClose={() => { if (!reinstall.isPending) setTarget(null); }}
            onSubmit={submitReinstall}
            busy={reinstall.isPending}
            error={reinstall.error}
          />
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {reconnectTarget && (
          <Suspense fallback={null}>
            <ReconnectDialog
              computer={reconnectTarget}
              thisMacIs={thisMacIsOther(reconnectTarget)}
              onClose={() => { if (!reconnect.isPending) setTarget(null); }}
              onSubmit={submitReconnect}
              busy={reconnect.isPending}
              error={reconnect.error}
              onCommand={opened.view === 'details' && opened.reconnect === 'command'}
              onAddInstead={(pick) => {
                reconnect.reset();
                setTarget(null);
                setCreatePick(pick);
                setCreateForm('fromRail');
              }}
            />
          </Suspense>
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {moveTarget && (
          <Suspense fallback={null}>
            <MoveComputerDialog
              computer={moveTarget}
              back={target?.action === 'moveBack'}
              stacked={!inline}
              onClose={() => setTarget(null)}
            />
          </Suspense>
        )}
      </AnimatePresence>
      <MountOnceOpen open={!!movingWorkspace}>
        <MoveWorkspaceDialog target={movingWorkspace} stacked={!inline} onClose={() => setMovingWorkspace(null)} />
      </MountOnceOpen>
      <AnimatePresence propagate>
        {keepAwakeTarget && (
          <KeepAwakeDialog
            computerId={keepAwakeTarget.computer_id}
            onClose={() => {
              setTarget(null);
              if (returnTo) onClose();
            }}
          />
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {backupOffTarget && (
          <FilesBackupOffDialog
            name={backupOffTarget.name}
            onClose={() => setTarget(null)}
            onConfirm={confirmFilesBackupOff}
          />
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {claudeCodeTarget && claudeCodeDialog && (claudeCodeDialog.action === 'remove' ? (
          <RemoveClaudeCodeTokenDialog target={claudeCodeTarget} stacked onClose={() => setClaudeCodeDialog(null)} />
        ) : (
          <ClaudeCodeTokenModal target={claudeCodeTarget} action={claudeCodeDialog.action} onClose={() => setClaudeCodeDialog(null)} />
        ))}
      </AnimatePresence>
      <AnimatePresence propagate>
        {primaryTarget && (
          <MakePrimaryDialog
            computer={primaryTarget}
            placement={placement}
            onClose={() => { if (!makePrimary.isPending) setTarget(null); }}
            onConfirm={confirmMakePrimary}
            busy={makePrimary.isPending}
            error={makePrimary.error}
          />
        )}
      </AnimatePresence>
    </>
  );
}

/**
 * What a computer's row says of its last removal. How one that waited on
 * Home alone ended is old news once Home has moved again since, and that a
 * workspace could not move is once it is no longer there (`stillThere`).
 */
function removalToTell(removal: ComputerRemoval | null | undefined, homeMove: WorkspaceMove | null | undefined, stillThere: boolean) {
  if (removal?.state === 'workspaces_not_moved' && !stillThere) return null;
  const endedWithHome = removal?.state === 'home_did_not_move' || (removal?.state === 'not_removed' && !removal.moved);
  return endedWithHome && removal.move_id !== homeMove?.move_id ? null : removal;
}

/** The way back's name, for the place the panel closes onto. */
function returnLabel(t: Translate, place: ComputersReturn): string {
  if (typeof place === 'object') return place.name;
  return place === 'settings' ? t('sidebar.settings', 'Settings') : CLAUDE_CODE_CONNECTION.display_name;
}

/** A refused remove request: a 409 the route names, in this app's words, else the server's sentence. */
function removeErrorMessage(err: unknown, t: Translate, placement: HomePlacement | undefined, name: string): string {
  const refusal = apiErrorStatus(err) === 409 ? apiErrorObject(err) : undefined;
  const code = typeof refusal?.code === 'string' ? refusal.code : undefined;
  const reason = apiErrorReason(err, t);
  // One a move met names its workspace. What runs on the computer holds them
  // all, and is told as the computer's.
  if (code && typeof refusal?.workspace_name === 'string' && code !== 'busy' && code !== 'command_running') {
    return notMovedMessage(refusal.workspace_name, name, { code, message: reason ?? '' }, t);
  }
  return removeRefusalMessage(code, reason, t, placement?.computer_name);
}

export default ComputersDialog;
