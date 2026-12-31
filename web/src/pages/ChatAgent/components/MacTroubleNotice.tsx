/**
 * What keeps this Mac or PC from being used through Remote control, and the
 * button that puts it right, in the panel every notice reads as. In Settings
 * it restores the connection; under a failed reply it also sends the message
 * again once the machine is back.
 */
import type { ReactNode } from 'react';
import type { useTranslation } from 'react-i18next';
import { CircleAlert, CirclePause, ShieldAlert, Unplug, WifiOff, type LucideIcon } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { NoticePanel, type NoticePanelProps, type NoticeTone } from '@/components/ui/notice-panel';
import { hereT, useHereT } from '@/lib/hereT';
import type { Computer } from '@/types/api';

import { useRestoreMac, type SendOnceConnected } from '../hooks/useRestoreMac';
import { awayDetail } from '../utils/connectionLine';
import { ownConnection } from '../utils/computerStatus';
import type { MacTrouble } from '../utils/macTrouble';

type Translate = ReturnType<typeof useTranslation>['t'];

/** Its words are `computers:thisMac.<trouble>`: `title`, `body`, and `manual` where it has one. */
interface Notice {
  icon: LucideIcon | 'busy';
  tone: NoticeTone;
  /** What fixes it from here. Left out while it mends itself. */
  fix?: { labelKey: string };
  /** The same button where it also sends a message again, if that reads differently. */
  send?: { labelKey: string };
  /** It has words of its own (`manual`) for a shell that can't fix it: what to do in the app menu or System Settings. */
  manual?: true;
}

const TRY_AGAIN = { labelKey: 'computers:thisMac.tryAgain' };

const NOTICE: Record<MacTrouble, Notice> = {
  stopped: {
    icon: Unplug,
    tone: 'warning',
    manual: true,
    fix: { labelKey: 'computers:thisMac.restart' },
    send: { labelKey: 'computers:thisMac.restartAndSend' },
  },
  reconnecting: { icon: 'busy', tone: 'quiet' },
  keepsStopping: { icon: CircleAlert, tone: 'danger', fix: TRY_AGAIN },
  paused: {
    icon: CirclePause,
    tone: 'quiet',
    manual: true,
    fix: { labelKey: 'computers:thisMac.resume' },
    send: { labelKey: 'computers:thisMac.resumeAndSend' },
  },
  held: {
    icon: ShieldAlert,
    tone: 'warning',
    manual: true,
    fix: { labelKey: 'computers:thisMac.openLoginItems' },
    send: { labelKey: 'computers:thisMac.openLoginItemsAndSend' },
  },
  noRoute: { icon: WifiOff, tone: 'warning', fix: TRY_AGAIN },
};

/** The ones a restart is asked for: under way, it is reconnecting, before the shell's next answer says so. */
const RESTARTS: ReadonlySet<MacTrouble> = new Set(['stopped', 'keepsStopping', 'noRoute']);

/** Why its logins fail, where its helper's report says it is something other than the network. */
function reportedWhy(t: Translate, computer: Computer): string | null {
  const connection = ownConnection(computer);
  return connection?.away?.reason === 'failing' ? awayDetail(t, connection.away, connection.way) : null;
}

/** For a reply this Mac failed: `resend` sends the message once the Mac is back, `now` at once. */
interface Sending {
  resend: SendOnceConnected;
  now: () => void;
}

/**
 * The notice as its panel's props, for a card that goes on from it to say the
 * Mac is back in the same panel, so a screen reader hears the change.
 */
export function macTroublePanel(translate: Translate, { trouble, computer, possible, restore, restoring, sending, onSeeWhy }: {
  trouble: MacTrouble;
  computer: Computer;
  /** Whether this shell can fix it; else the words say where the reader does. */
  possible: boolean;
  restore: () => void;
  restoring: boolean;
  sending?: Sending;
  /** Takes the reader to the Mac's checks. */
  onSeeWhy?: () => void;
}): NoticePanelProps {
  const t = hereT(translate);
  const waiting = !!sending?.resend.waiting;
  // A message waits on through a stop, which the app's own restarts are seeing to.
  const reconnecting = (restoring && RESTARTS.has(trouble)) || (waiting && trouble === 'stopped');
  const shown = reconnecting ? 'reconnecting' : trouble;
  const ui = NOTICE[shown];
  // A message that waits already has the plain fix.
  const label = sending && !waiting ? ui.send ?? ui.fix : ui.fix;
  const body = !possible && ui.manual ? 'manual' : 'body';
  return {
    role: 'status',
    keepsFocus: true,
    icon: ui.icon,
    tone: ui.tone,
    title: t(`computers:thisMac.${shown}.title`),
    children: (
      <>
        <div>{(shown === 'noRoute' && reportedWhy(t, computer)) || t(`computers:thisMac.${shown}.${body}`)}</div>
        {waiting && <div>{t('computers:thisMac.sendsOnceConnected')}</div>}
        {sending?.resend.expired && <div>{t('computers:thisMac.notSent')}</div>}
      </>
    ),
    actions: (label || waiting) && (
      <>
        {label && (possible || sending) && (
          <Button size="sm" variant={waiting ? 'outline' : 'default'} className="tap-target" disabled={restoring} onClick={possible ? restore : sending?.now}>
            {t(possible ? label.labelKey : TRY_AGAIN.labelKey)}
          </Button>
        )}
        {shown === 'noRoute' && onSeeWhy && (
          <Button size="sm" variant="outline" className="tap-target" onClick={onSeeWhy}>{t('computers:thisMac.seeWhy')}</Button>
        )}
        {waiting && (
          <Button size="sm" variant="outline" className="tap-target" onClick={sending.resend.cancel}>{t('common.cancel')}</Button>
        )}
      </>
    ),
  };
}

/** For a surface about the Mac itself. */
export function MacTroubleNotice({ trouble, computer, onSeeWhy, fix, className }: {
  trouble: MacTrouble;
  computer: Computer;
  onSeeWhy?: () => void;
  /** The machine's own fix, after the notice's, for a surface with no other line to hold it. */
  fix?: ReactNode;
  className?: string;
}) {
  const t = useHereT();
  const { possible, restore, restoring } = useRestoreMac();
  const panel = macTroublePanel(t, { trouble, computer, possible, restore: () => void restore(), restoring, onSeeWhy });
  return (
    <NoticePanel
      {...panel}
      actions={fix ? <>{panel.actions}{fix}</> : panel.actions}
      className={className}
    />
  );
}

/** What is wrong alone, for a card with one line to say it in. */
export function MacTroubleLine({ trouble, className }: { trouble: MacTrouble; className?: string }) {
  const t = useHereT();
  return <p className={className}>{t(`computers:thisMac.${trouble}.title`)}</p>;
}

/** The fix alone, for a row that already says what is wrong; nothing where this shell can't. `onPress` as it is pressed, since it goes. */
export function RestoreMacButton({ trouble, onPress }: { trouble: MacTrouble; onPress?: () => void }) {
  const t = useHereT();
  const { possible, restore, restoring } = useRestoreMac();
  const { fix } = NOTICE[trouble];
  if (!possible || !fix) return null;
  return (
    <Button size="sm" variant="outline" className="tap-target" disabled={restoring} aria-busy={restoring}
      onClick={() => {
        onPress?.();
        void restore();
      }}>
      {t(fix.labelKey)}
    </Button>
  );
}
