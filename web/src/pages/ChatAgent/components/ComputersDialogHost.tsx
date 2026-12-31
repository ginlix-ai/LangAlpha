/**
 * Mounts the computer dialogs once, at the page root, driven by
 * `computerPanelStore`. The gallery, a card's machine line and the disk
 * warnings in a chat all open them, and none of those share a parent below
 * the root.
 *
 * Being always mounted and reading the list, it is also where list-wide
 * bookkeeping lives: announcing spec-change and preparation outcomes and
 * forgetting disk warning dismissals once a disk recovers.
 */
import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';

import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { queryKeys } from '@/lib/queryKeys';
import type { Computer, ComputerSize, ResourceTier } from '@/types/api';

import {
  closeComputerSpec,
  closeComputersPanel,
  useComputersHost,
  useComputersPanel,
} from '../hooks/computerPanelStore';
import { computerOutcomeWatch, reduceComputerOutcomes } from '../hooks/computerOutcomes';
import { takePrepareFailures } from '../hooks/computerPreparation';
import { useComputerActions, useStopFirst } from '../hooks/useComputerActions';
import { invalidateMachine, invalidateMachineStorage, useComputerProviders, useComputers } from '../hooks/useComputers';
import { useTierQuota } from '../hooks/useTierQuota';
import { useResizeParam } from '../hooks/useMediumAction';
import ChangeSpecDialog from './ChangeSpecDialog';
import { ComputerMoveOutcomes } from './ComputerMoveOutcomes';
import ComputersDialog from './ComputersDialog';
import { useForgetRecoveredDismissals } from './DiskWarning';
import { specErrorFiles, specErrorFrom, specErrorFromOutcome, type SpecError } from './specErrors';
import { normalizeTier, tierLabel } from './tierUi';
import { WorkspaceMoveOutcomes } from './WorkspaceMoveOutcomes';
import { statusIsConnection } from '../utils/computerStatus';

/**
 * `currentWorkspaceId` is the workspace the page shows, which a computer's
 * removal can delete. `overSheet`: the page opens Change spec, and the
 * Computers panel from Claude Code's view, over a sheet of its own, which
 * steps back for them.
 * `planInPlace`: the page holds nothing a new tab would save, so the plan
 * page opens in this tab and the way back is one tab.
 *
 * A page that mounts it also takes `RESIZE_PARAM` off its address
 * (`useResizeParam`).
 */
function ComputersDialogHost({ currentWorkspaceId = null, overSheet = false, planInPlace = false }: {
  currentWorkspaceId?: string | null;
  overSheet?: boolean;
  planInPlace?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const queryClient = useQueryClient();
  useComputersHost(planInPlace);
  useResizeParam();
  // Change spec belongs to the page that opened it: left open, the next page
  // with a host (Settings, then a chat) would show it unasked.
  useEffect(() => closeComputerSpec, []);
  const { panel, opening, specComputerId, specRequest } = useComputersPanel();
  // Always on: the fan-out at the same root reads this list anyway, and the
  // outcome watch below needs every refetch, whoever triggered it.
  const { data, isFetching, isError, refetch } = useComputers();
  const computers = data?.computers;
  const specTarget = specComputerId
    ? computers?.find((c) => c.computer_id === specComputerId) ?? null
    : null;
  const { spec } = useComputerActions();
  const room = useStopFirst();
  const forgetStop = room.forget;
  const [specError, setSpecError] = useState<SpecError | null>(null);
  const { data: quota } = useTierQuota({ enabled: !!specTarget });
  const { data: providerData } = useComputerProviders({ enabled: !!specTarget });
  const specProvider = specTarget ? providerData?.providers.find((p) => p.kind === specTarget.kind) : undefined;

  useForgetRecoveredDismissals(computers);

  useEffect(() => {
    setSpecError(null);
    forgetStop();
  }, [specComputerId, forgetStop]);

  // A request can name a machine the list no longer holds (Settings read it
  // before it was removed), or come while the list cannot be read: read the
  // list once more, then let the request go, which also releases the
  // stale-build reload it holds.
  const recheckedSpec = useRef<string | null>(null);
  useEffect(() => {
    if (recheckedSpec.current !== specComputerId || specTarget) recheckedSpec.current = null;
    if (!specComputerId || specTarget || recheckedSpec.current) return;
    if (isFetching || (!computers && !isError)) return;
    recheckedSpec.current = specComputerId;
    void refetch().then((result) => {
      if (recheckedSpec.current !== specComputerId) return;
      recheckedSpec.current = null;
      if (!result.data?.computers.some((c) => c.computer_id === specComputerId)) closeComputerSpec();
    });
  }, [specComputerId, specTarget, computers, isFetching, isError, refetch]);

  // Any list read can be the one that sees an outcome land, so outcomes are
  // read off every new list rather than off a poll of our own. The watch is
  // set before anything is announced, so a second run over the same list
  // (StrictMode, a remount) finds these outcomes already handed out.
  useEffect(() => {
    if (!computers) return;
    const outcomes = reduceComputerOutcomes(computerOutcomeWatch.get(), computers);
    computerOutcomeWatch.set(outcomes.watch);
    const failures = takePrepareFailures(outcomes.idle);

    // The dialog may be closed long before a spec change settles, so the
    // outcome is reported wherever the user is: inline when the dialog is
    // still open on that computer, as a toast otherwise.
    for (const computer of outcomes.specChanges) {
      const change = computer.spec_change;
      if (!change) continue;
      // A new tier is a new disk, so the breakdown is re-read here and
      // nowhere else on this path.
      invalidateMachine(queryClient);
      invalidateMachineStorage(queryClient, computer.computer_id);
      // Whether Claude Code runs on it turns on its size.
      void queryClient.invalidateQueries({ queryKey: queryKeys.features.claudeCode() });
      const dialogOpen = specComputerId === computer.computer_id;
      if (change.state === 'succeeded') {
        toast({
          title: t('workspace.specUpdated', 'Computer spec updated'),
          description: t('computers:computer.spec.succeeded', '{{name}} now runs at {{tier}}.', {
            name: computer.name,
            tier: tierLabel(t, normalizeTier(change.target_tier)),
          }),
        });
        if (dialogOpen) closeComputerSpec();
        continue;
      }
      const error = specErrorFromOutcome(change, t);
      if (dialogOpen) {
        setSpecError(error);
        continue;
      }
      const files = specErrorFiles(error.files, t, locale);
      toast({
        variant: 'destructive',
        title: t('computers:computer.spec.failedTitle', 'Could not change the spec of {{name}}', { name: computer.name }),
        description: files.length > 0 ? `${error.message} ${files.join(', ')}` : error.message,
      });
    }

    // A new computer is prepared in the background and the user has usually
    // closed the dialog by the time it lands, so its outcome is a toast.
    if (outcomes.preparations.length === 0) return;
    // The row has its sandbox now, or is back at stopped after a failure:
    // either way the cached copy is out of date.
    invalidateMachine(queryClient);
    for (const { computer, ready } of outcomes.preparations) {
      if (ready) {
        toast({
          title: t('computers:computer.prepare.readyTitle', '{{name}} is ready', { name: computer.name }),
          description: t('computers:computer.prepare.readyDesc', 'You can create workspaces on it now.'),
        });
        continue;
      }
      const reason = failures.get(computer.computer_id);
      // A machine the user brings has no Start: its page offers Try again.
      const retry = statusIsConnection(computer)
        ? t('computers:computer.prepare.retryHintOwn')
        : t('computers:computer.prepare.retryHint', 'Start it to try again.');
      toast({
        variant: 'destructive',
        title: t('computers:computer.prepare.failedTitle', "Couldn't prepare {{name}}", { name: computer.name }),
        // The server's reason is its own sentence, so the hint gets a line of its own.
        description: reason ? <>{reason}<br />{retry}</> : retry,
      });
    }
  }, [computers, specComputerId, queryClient, t, locale]);

  const submitSpec = (size: ResourceTier | ComputerSize, stopFirst: Computer | null) => {
    if (!specComputerId) return;
    setSpecError(null);
    room.change(
      stopFirst,
      (onError) => spec.mutate({ computerId: specComputerId, size, planChanged: specRequest?.planChanged }, { onError }),
      (err) => setSpecError(specErrorFrom(err, t, typeof size === 'string' ? size : undefined)),
    );
  };

  return (
    <>
      <ComputersDialog
        panel={panel}
        opening={opening}
        onClose={closeComputersPanel}
        // One panel at a time: Change spec opened from a row takes the
        // Computers panel's place until it closes.
        covered={!!specTarget}
        currentWorkspaceId={currentWorkspaceId}
        // Claude Code's view is a sheet where the page has one (Settings),
        // and steps back for the panel as it does for Change spec.
        stacked={overSheet && panel?.returnTo === 'claudeCode'}
      />
      <ChangeSpecDialog
        target={specTarget}
        request={specRequest}
        planInPlace={planInPlace}
        onClose={closeComputerSpec}
        onSubmit={submitSpec}
        busy={spec.isPending || room.stopping}
        computers={computers}
        quota={quota}
        provider={specProvider}
        error={room.error ? specErrorFrom(room.error, t) : specError}
        // Opened from a disk warning there is no Computers panel to dim the page.
        stacked={!!panel || overSheet}
      />
      {/* The workspace menu hosts tell how a move ended too; this one covers
          a page with none of them mounted, such as a chat on a phone, which
          is where make-primary's move of Home can end. */}
      <WorkspaceMoveOutcomes />
      <ComputerMoveOutcomes computers={computers} />
    </>
  );
}

export default ComputersDialogHost;
