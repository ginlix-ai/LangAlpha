/**
 * The first way back for a Windows PC that went offline: checking the
 * connection and starting it again. The desktop app on that PC does so itself;
 * a browser there opens the program its setup left, by its link; from anywhere
 * else the person is told where that is. What it cannot put right it sends
 * back here, to a new setup or the command for one.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { buttonClass, buttonSlot } from '@/components/ui/button-class';
import { clientOs } from '@/lib/clientOs';
import type { Computer } from '@/types/api';

import { useRestoreMac } from '../hooks/useRestoreMac';
import { Working } from './sshSetup';

/** The fix where the app runs on that PC. */
export function ThisPcFix({ computer, onSetUpAgain }: { computer: Computer; onSetUpAgain: () => void }) {
  const { t } = useTranslation();
  const { restore, restoring } = useRestoreMac();
  const [tried, setTried] = useState(false);
  if (computer.status === 'running') return <Connected computer={computer} />;
  return (
    <div className="flex flex-col gap-3 text-sm" data-testid="this-pc-fix">
      <p>{t('computers:computer.reconnect.fix.thisPc')}</p>
      <div className="flex flex-wrap gap-2">
        <Button type="button" disabled={restoring} onClick={() => void restore().finally(() => setTried(true))}>
          {t('computers:thisMac.restart')}
        </Button>
        <Button type="button" variant="outline" disabled={restoring} onClick={onSetUpAgain}>
          {t('computers:computer.reconnect.fix.setUpAgain')}
        </Button>
      </div>
      <div role="status" className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
        {restoring
          ? <Working>{t('computers:computer.reconnect.fix.restarting')}</Working>
          : tried && t('computers:computer.reconnect.fix.stillAway')}
      </div>
    </div>
  );
}

function Connected({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  return <p role="status" className="text-sm">{t('computers:computer.reconnect.fix.connected', { name: computer.name })}</p>;
}

export function WindowsFix({ computer, link, onUseCommand }: {
  computer: Computer;
  /** Null until the server has said it. */
  link: string | null;
  onUseCommand: () => void;
}) {
  const { t } = useTranslation();
  const [opened, setOpened] = useState(false);
  const here = clientOs() === 'windows';
  if (computer.status === 'running') return <Connected computer={computer} />;
  const label = t('computers:computer.reconnect.fix.open');
  return (
    <div className="flex flex-col gap-3 text-sm" data-testid="windows-fix">
      <p>{t(here ? 'computers:computer.reconnect.fix.here' : 'computers:computer.reconnect.fix.there')}</p>
      <div className="flex flex-wrap gap-2">
        {here && (link ? (
          <a href={link} {...buttonSlot()} className={buttonClass({})} onClick={() => setOpened(true)}>{label}</a>
        ) : <Button type="button" disabled>{label}</Button>)}
        <Button type="button" variant="outline" onClick={onUseCommand}>
          {t('computers:computer.reconnect.fix.useCommand')}
        </Button>
      </div>
      {here && (
        <div className="flex flex-col gap-1 text-xs" style={{ color: 'var(--color-text-secondary)' }}>
          <div role="status">
            {opened && <Working>{t('computers:computer.reconnect.fix.opened')}</Working>}
          </div>
          <p>{t(opened ? 'computers:computer.reconnect.fix.notOpened' : 'computers:computer.reconnect.fix.elsewhere')}</p>
        </div>
      )}
    </div>
  );
}
