/**
 * A turn a machine did not answer, worded for the computer the failure
 * names, else the workspace's: a Chief of Staff works on computers other than
 * the one its page shows. A shared view has no workspace, so its card names
 * no machine.
 *
 * Only the thread's latest reply can be sent again, so only its card
 * (`onRetry`) follows the machine from there: what is wrong with it now, and
 * the way on. An earlier one keeps what was true of it, in general words.
 */
import type { ReactNode } from 'react';
import { AlertTriangle, CircleCheck, Clock, Unplug } from 'lucide-react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { NoticePanel } from '@/components/ui/notice-panel';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useWorkspace } from '@/hooks/useWorkspace';
import { chatTime } from '@/lib/format';
import type { Computer } from '@/types/api';
import type { StructuredError } from '@/utils/rateLimitError';

import { useWorkspaceId } from '../contexts/WorkspaceContext';
import { useAwayComputer } from '../hooks/useAwayComputer';
import { useComputer } from '../hooks/useComputers';
import { useOpenComputers } from '../hooks/useOpenComputers';
import { useThisMac } from '../hooks/useRemoteControl';
import { useSendOnceConnected } from '../hooks/useRestoreMac';
import {
  awayMachineOf, NOT_CONNECTED_CODE, SERVICE_CODE, unreachableNow, unreachableTurnCopy, type AwayMachine,
} from '../utils/computerAway';
import { awayDetail, networkWords } from '../utils/connectionLine';
import { ownConnection } from '../utils/computerStatus';
import { macTroublePanel } from './MacTroubleNotice';
import { startFailureView } from './startFailure';

export function ComputerUnreachableCard({ err, onRetry }: { err: StructuredError; onRetry?: () => void }) {
  const workspaceId = useWorkspaceId();
  const { data: workspace } = useWorkspace(workspaceId);
  const named = err.unreachable;
  const computerId = workspaceId ? named?.computerId ?? workspace?.computer_id ?? null : null;
  const { data: computer } = useComputer(computerId);
  // One the list read does not hold (null, not still loading) is named as
  // the failure named it.
  const machine = computer === null && named?.computerName
    ? { ...awayMachineOf(null), name: named.computerName }
    : awayMachineOf(computer);
  if (onRetry && computerId && named?.code !== SERVICE_CODE) {
    return (
      <LiveCard
        // Paired anew it is another machine under the same id, so a message
        // waiting for the old one goes with its card.
        key={`${computerId} ${computer?.ssh?.fingerprint ?? ''}`}
        computerId={computerId}
        listed={computer}
        code={named?.code}
        machine={machine}
        onRetry={onRetry}
      />
    );
  }
  return <PastCard code={named?.code} machine={machine} onRetry={onRetry} />;
}

/** What the failure itself says, wherever nothing more is known of the machine. */
function PastCard({ code, machine, onRetry, reconnect }: {
  code: string | undefined;
  machine: AwayMachine;
  onRetry?: () => void;
  /** The button that reconnects the machine, where that may bring it back. */
  reconnect?: ReactNode;
}) {
  const { t } = useTranslation();
  const { title, detail } = unreachableTurnCopy(t, code, machine);
  // The service's own gateway being down is a failure; a machine that is
  // off is something its owner can put right.
  const service = code === SERVICE_CODE;
  return (
    <NoticePanel
      icon={service ? AlertTriangle : Unplug}
      tone={service ? 'danger' : 'warning'}
      title={title}
      actions={onRetry && <><Button size="sm" className="tap-target" onClick={onRetry}>{t('computers:thisMac.tryAgain')}</Button>{reconnect}</>}
    >
      {detail}
    </NoticePanel>
  );
}

function LiveCard({ computerId, listed, code, machine, onRetry }: {
  computerId: string;
  /** Its row as last read, which says whether it is this Mac, the server answering or not. */
  listed: Computer | null | undefined;
  code: string | undefined;
  machine: AwayMachine;
  onRetry: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const computer = useAwayComputer(computerId);
  // Only a machine the app's helper answers for can be this one.
  const thisMac = useThisMac({ enabled: !!listed?.ssh?.helper });
  const openComputers = useOpenComputers();
  const here = listed ? thisMac.of(listed) : null;
  // Held here, above what the card shows: another read of the shell can see
  // the Mac connect before the wait does, and the message must still go.
  const resend = useSendOnceConnected(onRetry, listed?.ssh?.fingerprint);
  const trouble = here?.trouble ?? (resend.waiting ? 'reconnecting' : null);
  if (listed && trouble) {
    return (
      <NoticePanel
        {...macTroublePanel(t, {
          trouble,
          computer: listed,
          possible: resend.possible,
          restore: resend.start,
          restoring: resend.restoring,
          sending: { resend, now: onRetry },
          onSeeWhy: () => openComputers({ view: 'details', computerId, focus: 'connection' }),
        })}
      />
    );
  }

  const reconnect = computer?.status === 'stopped' && startFailureView(computer)?.remedy === 'reconnect' && (
    <Button size="sm" variant="outline" className="tap-target" onClick={() => openComputers({ view: 'details', computerId, reconnect: true })}>
      {t('computer.startFailure.reconnect')}
    </Button>
  );
  // The shell sees this Mac connect before the server's list says so.
  const state = here && thisMac.status?.helper === 'connected' ? { kind: 'back' as const } : unreachableNow(computer);
  if (!state || (state.kind === 'back' && code !== NOT_CONNECTED_CODE)) return <PastCard code={code} machine={machine} onRetry={onRetry} reconnect={reconnect} />;
  const name = machine.mac ? null : machine.name;
  const say = (key: string, values?: Record<string, string>) =>
    t(`chatView:chat.computerUnreachable.${key}${name ? 'Named' : 'Mac'}`, { name, ...values });
  const button = (label: string, onClick: () => void) =>
    <Button size="sm" className="tap-target" onClick={onClick}>{label}</Button>;
  if (state.kind === 'elsewhere') {
    return (
      <NoticePanel role="status" icon={Unplug} tone="warning" title={say('elsewhere')}
        actions={button(t('chatView:chat.computerUnreachable.openDetails'), () => openComputers({ view: 'details', computerId }))}>
        {t('chatView:chat.computerUnreachable.elsewhereDetail')}
      </NoticePanel>
    );
  }
  if (state.kind === 'back') {
    // Back, and likely to go again: say so where the message just failed.
    const network = computer && ownConnection(computer)?.helper?.network;
    return (
      <NoticePanel role="status" icon={CircleCheck} title={say('back')}
        actions={button(t('chatView:chat.computerUnreachable.sendAgain'), onRetry)}>
        {network ? networkWords(t, network) : t('chatView:chat.computerUnreachable.backDetail')}
      </NoticePanel>
    );
  }
  return (
    <NoticePanel role="status" icon={Clock}
      title={say('since', { time: chatTime(state.since, locale, now) })}
      actions={<>{button(t('computers:thisMac.tryAgain'), onRetry)}{reconnect}</>}>
      {state.away ? awayDetail(t, state.away, state.way) : unreachableTurnCopy(t, code, machine).detail}
    </NoticePanel>
  );
}
