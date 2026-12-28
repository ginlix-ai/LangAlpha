/**
 * Connecting a Linux or WSL computer by one command run on it, two ways to the
 * same helper on the same pairing: the CLI on npm, for a machine with Node.js,
 * or the server's script. Reconnecting takes the same one, which installs the
 * helper again where it is broken or gone.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { SegmentedControl } from '@/components/ui/segmented-control';
import { CopyBox } from './CopyBox';
import type { HelperInstaller } from './sshSetupState';

export function LinuxCommand({ installer, localOnly, busy, username }: {
  installer: HelperInstaller;
  /** The command reaches this server only from the computer running it. */
  localOnly: boolean;
  busy: boolean;
  /** The login a computer being reconnected works as, to run it as. */
  username?: string;
}) {
  const { t } = useTranslation();
  const [way, setWay] = useState<'npx' | 'script'>('npx');
  const cli = way === 'npx' ? installer.cliCommand : null;
  return (
    <div className="flex flex-col gap-3 text-[var(--color-text-secondary)]">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p className="text-sm font-medium text-[var(--color-text-primary)]">
          {username
            ? t('computers:computer.reconnect.runThere', { username })
            : t(localOnly ? 'computer.ssh.runHere' : 'computer.ssh.runThere')}
        </p>
        {installer.cliCommand && (
          <SegmentedControl<'npx' | 'script'>
            label={t('computer.ssh.addLinux')}
            value={way}
            onChange={setWay}
            disabled={busy}
            options={[
              { value: 'npx', label: t('computer.ssh.withNode') },
              { value: 'script', label: t('computer.ssh.withoutNode') },
            ]}
          />
        )}
      </div>
      {/* Keyed so that a Copied from one never shows on the other. */}
      <CopyBox key={way} text={cli ?? installer.command} label={t('computer.ssh.commandLabel')} />
      {!cli && (
        <a href={installer.scriptUrl} target="_blank" rel="noopener noreferrer" className="self-start underline underline-offset-2">
          {t('computer.ssh.viewScript')}
        </a>
      )}
      {username && <p className="text-(--color-text-tertiary)">{t('computers:computer.reconnect.reinstalls')}</p>}
    </div>
  );
}
