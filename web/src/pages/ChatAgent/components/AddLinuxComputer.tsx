/**
 * Adding a Linux or WSL computer by one command run on it, two ways to the
 * same helper: the CLI on npm, for a machine with Node.js, which signs in and
 * adds the computer itself, or the server's script, whose machine comes back
 * here to be added. Reconnecting a machine is `LinuxHelperSetup`.
 */
import { useTranslation } from 'react-i18next';

import { SegmentedControl } from '@/components/ui/segmented-control';
import { CopyBox } from './CopyBox';
import type { HelperInstaller } from './sshSetupState';

/** As one word to a POSIX shell. */
const shellQuote = (text: string) => `'${text.replaceAll("'", String.raw`'\''`)}'`;

export function AddLinuxComputer({ installer, cliName, npx, onPickNpx, busy }: {
  installer: HelperInstaller;
  /** What the CLI is to call the computer, blank for its own name; null offers the script alone. */
  cliName: string | null;
  /** The CLI's command is the one shown, not the script's. */
  npx: boolean;
  onPickNpx: (npx: boolean) => void;
  busy: boolean;
}) {
  const { t } = useTranslation();
  const cli = cliName !== null && installer.cliCommand
    ? installer.cliCommand + (cliName ? ` --name ${shellQuote(cliName)}` : '') : null;
  return (
    <div className="flex flex-col gap-3 text-[var(--color-text-secondary)]">
      <div>
        <p className="text-sm font-medium text-[var(--color-text-primary)]">{t('computer.ssh.addLinux')}</p>
        <p>{t('computer.ssh.runThere')}</p>
      </div>
      {cli && (
        <div>
          <SegmentedControl<'npx' | 'script'>
            label={t('computer.ssh.addLinux')}
            value={npx ? 'npx' : 'script'}
            onChange={(way) => onPickNpx(way === 'npx')}
            disabled={busy}
            options={[
              { value: 'npx', label: t('computer.ssh.withNode') },
              { value: 'script', label: t('computer.ssh.withoutNode') },
            ]}
          />
        </div>
      )}
      {/* Keyed so that a Copied from one never shows on the other. */}
      <CopyBox key={npx ? 'npx' : 'script'} text={(npx && cli) || installer.command} label={t('computer.ssh.commandLabel')} />
      {npx ? <p>{t('computer.ssh.npxNote')}</p> : (
        <p>
          {t('computer.ssh.scriptNote')}{' '}
          <a href={installer.scriptUrl} target="_blank" rel="noopener noreferrer" className="underline underline-offset-2">
            {t('computer.ssh.viewScript')}
          </a>
        </p>
      )}
      <p>{t('computer.ssh.helperRuns')}</p>
      {!npx && (
        <details className="[overflow-wrap:anywhere]">
          <summary className="cursor-pointer">{t('computer.ssh.linuxSources')}</summary>
          <p className="mt-1">{t('computer.ssh.linuxSourceHelp')}</p>
        </details>
      )}
    </div>
  );
}
