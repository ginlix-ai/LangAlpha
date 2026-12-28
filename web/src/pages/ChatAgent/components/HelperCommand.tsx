/**
 * Connecting a computer by one command run on it: a Windows PC, whose command
 * makes a Linux environment there for the helper, or a Linux or WSL machine,
 * by the CLI on npm where it has Node.js or by the server's script. Each puts
 * the same helper on the same pairing. Reconnecting takes the same ones, which
 * install the helper again where it is broken or gone.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';

import { SegmentedControl } from '@/components/ui/segmented-control';
import { clientOs } from '@/lib/clientOs';
import { CopyBox } from './CopyBox';
import type { HelperInstaller } from './sshSetupState';

type Way = 'windows' | 'npx' | 'script';

export function HelperCommand({ installer, localOnly, busy, username, only }: {
  installer: HelperInstaller;
  /** The command reaches this server only from the computer running it. */
  localOnly: boolean;
  busy: boolean;
  /** The login a computer being reconnected works as, to run it as. */
  username?: string;
  /** The system the machine runs, where the form already knows it. */
  only?: 'windows' | 'linux';
}) {
  const { t } = useTranslation();
  const windows = only === 'linux' ? null : installer.windows;
  const commands: Array<{ way: Way; text: string; label: string; script?: string }> = [];
  if (windows) commands.push({ way: 'windows', text: windows.command, label: 'Windows', script: windows.scriptUrl });
  if (only !== 'windows') {
    if (installer.cliCommand) {
      commands.push({
        way: 'npx', text: installer.cliCommand,
        label: windows ? t('computers:computer.ssh.linuxWithNode') : t('computer.ssh.withNode'),
      });
    }
    commands.push({
      way: 'script', text: installer.command, script: installer.scriptUrl,
      label: !installer.cliCommand ? 'Linux' : windows ? t('computers:computer.ssh.linuxWithoutNode') : t('computer.ssh.withoutNode'),
    });
  }
  // Null until picked: a computer to reconnect that is not `linux` is a PC,
  // and a new one is most often the one being looked at.
  const [picked, setPicked] = useState<Way | null>(null);
  const first = windows && (username || only || clientOs() === 'windows') ? 'windows' : commands.find((c) => c.way !== 'windows')?.way;
  const shown = commands.find((c) => c.way === (picked ?? first)) ?? commands[0];
  // On a PC the browser is on the computer that runs the server, so "your PC" is right.
  const here = localOnly && !(shown.way === 'windows' && clientOs() === 'windows');
  return (
    <div className="flex flex-col gap-3 text-[var(--color-text-secondary)]">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p className="text-sm font-medium text-[var(--color-text-primary)]">
          {username
            ? shown.way === 'windows' ? t('computers:computer.reconnect.runOnPc') : t('computers:computer.reconnect.runThere', { username })
            : here ? t('computer.ssh.runHere')
              : t(shown.way === 'windows' ? 'computers:computer.ssh.runOnPc' : 'computer.ssh.runThere')}
        </p>
        {commands.length > 1 && (
          <SegmentedControl<Way>
            label={t('computers:computer.ssh.whichCommand')}
            value={shown.way}
            onChange={setPicked}
            disabled={busy}
            options={commands.map((c) => ({ value: c.way, label: c.label }))}
          />
        )}
      </div>
      {/* Keyed so that a Copied from one never shows on the other. */}
      <CopyBox key={shown.way} text={shown.text} label={t('computer.ssh.commandLabel')} />
      {shown.way === 'windows' && !username && <p>{t('computers:computer.ssh.windowsNote')}</p>}
      {shown.script && (
        <a href={shown.script} target="_blank" rel="noopener noreferrer" className="self-start underline underline-offset-2">
          {t('computer.ssh.viewScript')}
        </a>
      )}
      {username && <p className="text-(--color-text-tertiary)">{t('computers:computer.reconnect.reinstalls')}</p>}
    </div>
  );
}
