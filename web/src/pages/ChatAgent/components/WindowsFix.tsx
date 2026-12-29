/**
 * The first way back for a Windows PC that went offline: the program its setup
 * left there, which checks the connection and starts it again. A browser on
 * that PC opens it by its link; from anywhere else the person is told where it
 * is. What it cannot put right it sends back here, to the command.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { Button } from '@/components/ui/button';
import { buttonClass, buttonSlot } from '@/components/ui/button-class';
import { clientOs } from '@/lib/clientOs';
import type { Computer } from '@/types/api';

import { Working } from './sshSetup';

export function WindowsFix({ computer, link, onUseCommand }: {
  computer: Computer;
  /** Null until the server has said it. */
  link: string | null;
  onUseCommand: () => void;
}) {
  const { t } = useTranslation();
  const [opened, setOpened] = useState(false);
  const here = clientOs() === 'windows';
  if (computer.status === 'running') {
    return <p role="status" className="text-sm">{t('computers:computer.reconnect.fix.connected', { name: computer.name })}</p>;
  }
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
