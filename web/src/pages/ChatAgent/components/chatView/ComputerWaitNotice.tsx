/**
 * A turn whose computer dropped, as one row in the reply's place: tried again
 * for a minute, then waiting. The turn goes on by itself once the computer is
 * back, and the buttons are the ways not to wait: answer without the computer,
 * carry on from its backup on a cloud computer, or stop. The row keeps its
 * height and place from the first try on, so only its words change.
 */
import { useRef, useState, type ReactNode } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Unplug } from 'lucide-react';

import { MountOnceOpen } from '@/components/MountOnceOpen';
import { Button } from '@/components/ui/button';
import { Loader } from '@/components/ui/loader';
import { toast } from '@/components/ui/use-toast';
import { useWorkspace } from '@/hooks/useWorkspace';
import { isHomeWorkspace } from '@/lib/homeWorkspace';
import { lazyWithMotion } from '@/lib/lazyWithMotion';
import { rereadComputerWaits } from '@/lib/threadLifecycle/computerWait';

import { useComputer, useComputers } from '../../hooks/useComputers';
import type { ComputerWait } from '../../session/computerWait';
import { answerWithoutComputer } from '../../utils/api';
import { SERVICE_CODE, waitText } from '../../utils/computerAway';
import { liveComputers, takesWorkspaces } from '../../utils/computerStatus';

const MoveWorkspaceDialog = lazyWithMotion(() => import('../MoveWorkspaceDialog'));

interface ComputerWaitNoticeProps {
  threadId: string;
  workspaceId: string;
  /** The wait, once the turn has ended its stream for it; null while the
   *  stream still tries the computer. */
  wait: ComputerWait | null;
  /** The turn had begun its work when its computer dropped. */
  began: boolean;
  /** The reader sent the turn, so what becomes of it is theirs to say. */
  mine: boolean;
  onStop: () => void;
}

export function ComputerWaitNotice({ threadId, workspaceId, wait, began, mine, onStop }: ComputerWaitNoticeProps) {
  const { t } = useTranslation();
  const { data: workspace } = useWorkspace(workspaceId);
  const { data: computer } = useComputer(wait?.computerId ?? workspace?.computer_id ?? null);
  const cloudId = useCloudComputer(workspaceId, wait);
  const queryClient = useQueryClient();
  const [movingTo, setMovingTo] = useState<string | null>(null);
  const answer = useMutation({
    mutationFn: (runId: string) => answerWithoutComputer(threadId, runId),
    onError: () => {
      toast({ description: t('chatView:computerWait.answerFailed'), variant: 'destructive' });
      // Refused once the wait is over, which this page may not have heard.
      void rereadComputerWaits(queryClient, threadId);
    },
  });
  const stop = { label: t(`chatView:computerWait.${began ? 'stop' : 'cancel'}`), onClick: onStop };
  if (!wait) return <WaitRow busy title={waitText(t, 'reconnecting', undefined, computer)} ways={mine ? [stop] : []} />;
  // Asked and accepted: the turn starts within seconds, and its start takes the row away.
  if (answer.isPending || (answer.isSuccess && answer.variables === wait.runId)) {
    return <WaitRow busy title={t('chatView:computerWait.answering')} />;
  }
  const ways = [stop];
  if (cloudId) ways.unshift({ label: t('chatView:computerWait.useCloud'), onClick: () => setMovingTo(cloudId) });
  if (wait.answersWithout) ways.unshift({ label: t('chatView:computerWait.answerNow'), onClick: () => answer.mutate(wait.runId) });
  return (
    <>
      <WaitRow
        title={waitText(t, 'offline', wait.outage ? SERVICE_CODE : undefined, computer, wait.computerName)}
        ways={mine ? ways : []}
      >
        {t(`chatView:computerWait.${began ? 'paused' : mine ? 'parked' : 'parkedOther'}${wait.outage ? 'Service' : ''}`)}
      </WaitRow>
      <MountOnceOpen open={!!movingTo}>
        <MoveWorkspaceDialog
          target={movingTo && workspace ? { workspace_id: workspaceId, name: workspace.name, computer_id: workspace.computer_id } : null}
          restoreOn={movingTo}
          onClose={() => setMovingTo(null)}
        />
      </MountOnceOpen>
    </>
  );
}

/** The words, then the buttons at the row's end; where they don't share a line
 *  the buttons take the next one, filling it on a phone. */
function WaitRow({ busy = false, title, ways = [], children }: {
  busy?: boolean;
  title: string;
  ways?: { label: string; onClick: () => void }[];
  children?: ReactNode;
}) {
  const words = useRef<HTMLSpanElement>(null);
  return (
    <div className="flex min-h-11.5 flex-wrap items-center gap-x-4 gap-y-2 rounded-xl border border-(--color-border-default) py-2 pr-2 pl-3.5 text-[0.8125rem]/5 max-sm:px-3 max-sm:py-3">
      <div className="flex min-w-0 flex-auto gap-2.5">
        <span aria-hidden="true" className="flex h-5 w-4 shrink-0 items-center justify-center">
          {busy
            ? <Loader size={14} className="text-(--color-accent-primary)" />
            : <Unplug size={16} strokeWidth={1.75} className="text-(--color-warning)" />}
        </span>
        <span ref={words} tabIndex={-1} role="status" className="flex min-w-0 flex-wrap gap-x-2 outline-none">
          <span className="min-w-0 font-medium wrap-break-word text-(--color-text-primary)">{title}</span>
          {children && <span className="text-(--color-text-secondary)">{children}</span>}
        </span>
      </div>
      {ways.length > 0 && (
        // A pressed button goes with its row's state, so the words take the focus from it.
        <div className="flex flex-wrap gap-1.5 max-sm:w-full" onClick={() => words.current?.focus()}>
          {ways.map((way) => (
            <Button
              key={way.label}
              variant="outline"
              className="tap-target h-7 border-(--color-border-default) px-2.5 py-0 text-xs text-(--color-text-primary) max-sm:h-8 max-sm:flex-auto max-sm:px-1"
              onClick={way.onClick}
            >
              {way.label}
            </Button>
          ))}
        </div>
      )}
    </div>
  );
}

/** The cloud computer the workspace can carry on from its backup on, or null:
 *  Home has a stand-in of its own, and a workspace with no backup would lose
 *  its files. */
function useCloudComputer(workspaceId: string, wait: ComputerWait | null): string | null {
  const { data: workspace } = useWorkspace(workspaceId);
  const { data } = useComputers({ enabled: !!wait });
  if (!wait || !workspace?.files_backed_up_at || isHomeWorkspace(workspace)) return null;
  const computers = liveComputers(data?.computers);
  // Only the owner of the machine it is on may move it.
  if (!computers.some((c) => c.computer_id === workspace.computer_id && c.kind === 'ssh')) return null;
  const clouds = computers.filter((c) => c.kind !== 'ssh' && takesWorkspaces(c));
  return (clouds.find((c) => c.status === 'running') ?? clouds[0])?.computer_id ?? null;
}
