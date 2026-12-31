/**
 * A turn whose computer dropped, as one row in the reply's place: tried again
 * for a minute, then waiting. The turn goes on by itself once the computer is
 * back, and the buttons are the ways not to wait: answer without the computer,
 * carry on from its backup on a cloud computer, or stop. The row keeps its
 * height and place from the first try on, so only its words change.
 */
import type { ReactNode } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Unplug } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { NoticePanel } from '@/components/ui/notice-panel';
import { toast } from '@/components/ui/use-toast';
import { useWorkspace } from '@/hooks/useWorkspace';
import { rereadComputerWaits } from '@/lib/threadLifecycle/computerWait';

import { useComputer } from '../../hooks/useComputers';
import type { ComputerWait } from '../../session/computerWait';
import { answerWithoutComputer } from '../../utils/api';
import { SERVICE_CODE, waitText } from '../../utils/computerAway';
import { useCloudRestore } from './useCloudRestore';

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
  const cloud = useCloudRestore(workspaceId, !!wait);
  const queryClient = useQueryClient();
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
  if (cloud.open) ways.unshift({ label: t('chatView:computerWait.useCloud'), onClick: cloud.open });
  if (wait.answersWithout) ways.unshift({ label: t('chatView:computerWait.answerNow'), onClick: () => answer.mutate(wait.runId) });
  return (
    <>
      <WaitRow
        title={waitText(t, 'offline', wait.outage ? SERVICE_CODE : undefined, computer, wait.computerName)}
        ways={mine ? ways : []}
      >
        {t(`chatView:computerWait.${began ? 'paused' : mine ? 'parked' : 'parkedOther'}${wait.outage ? 'Service' : ''}`)}
      </WaitRow>
      {cloud.dialog}
    </>
  );
}

/** The notice (`NoticePanel`), its buttons all outlined: the turn goes on by itself. */
function WaitRow({ busy = false, title, ways = [], children }: {
  busy?: boolean;
  title: string;
  ways?: { label: string; onClick: () => void }[];
  children?: ReactNode;
}) {
  return (
    <NoticePanel
      role="status"
      // A pressed button goes with its row's state.
      keepsFocus
      icon={busy ? 'busy' : Unplug}
      tone="warning"
      title={title}
      actions={ways.length > 0 && ways.map((way) => (
        <Button key={way.label} size="sm" variant="outline" className="tap-target" onClick={way.onClick}>{way.label}</Button>
      ))}
    >
      {children}
    </NoticePanel>
  );
}
