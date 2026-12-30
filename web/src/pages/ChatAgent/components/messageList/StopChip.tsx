import React from 'react';
import { useTranslation } from 'react-i18next';
import { Building2, CircleEllipsis, CircleSlash, StopCircle, WifiOff, type LucideIcon } from 'lucide-react';
import { useAccount } from '@/hooks/useAccount';
import type { TurnStop } from '@/types/chat';

/** How a stopped turn's stop is worded, with its icon: the user's own stop,
 *  their account's suspension, a computer that stopped answering, or a reply
 *  the model never finished. */
// eslint-disable-next-line react-refresh/only-export-components
export function useStopWords(): (stop: TurnStop) => [LucideIcon, string] {
  const { t } = useTranslation();
  const { orgT } = useAccount();
  return (stop) => (stop === 'suspension'
    ? [Building2, orgT('org:organization.suspended.turnStopped')]
    : stop === 'computer_lost'
      ? [WifiOff, t('chatView:chat.computerLostChip')]
      : stop === 'not_sent'
        ? [WifiOff, t('chatView:computerWait.notSent')]
      : stop === 'length'
        ? [CircleEllipsis, t('chatView:chat.cutOffChip')]
        : stop === 'refusal'
          ? [CircleSlash, t('chatView:chat.declinedChip')]
          : [StopCircle, t('chatView:chat.stoppedChip')]);
}

/** The chip closing a stopped turn, in quiet ink, not red: none of its
 *  causes is a fault of the turn. */
export function StopChip({ stop }: { stop: TurnStop }): React.ReactElement {
  const [Icon, label] = useStopWords()(stop);
  return (
    <div
      className="inline-flex items-center gap-1.5 self-start mt-1 text-xs"
      style={{ color: 'var(--color-text-tertiary)' }}
    >
      <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
      <span>{label}</span>
    </div>
  );
}
