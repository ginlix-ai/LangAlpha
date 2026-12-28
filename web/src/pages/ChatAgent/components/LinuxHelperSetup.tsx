import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { CopyBox } from './CopyBox';
import { installHelper } from './helperApt';
import type { HelperInstaller } from './sshSetupState';

function InstallPackage() {
  const { t } = useTranslation();
  return (
    <details className="space-y-2">
      <summary className="cursor-pointer font-medium">{t('computer.ssh.installApt')}</summary>
      <p>{t('computer.ssh.aptScope')}</p>
      <CopyBox text={installHelper} label={t('computer.ssh.aptCommand')} />
    </details>
  );
}

export function AdoptHelper() {
  const { t } = useTranslation();
  return (
    <div className="space-y-2 text-[13px] text-[var(--color-text-secondary)]">
      <InstallPackage />
      <details className="space-y-2">
        <summary className="cursor-pointer">{t('computer.ssh.migrate')}</summary>
        <p>{t('computer.ssh.adoptInfo')}</p>
        <CopyBox text="langalpha-helper adopt" label={t('computer.ssh.adoptCommand')} />
      </details>
    </div>
  );
}

export function LinuxHelperSetup({ url, installer, code, failed, busy, onRefresh }: {
  url: string;
  installer: HelperInstaller | null;
  code: string | null;
  failed: boolean;
  busy: boolean;
  onRefresh: () => void;
}) {
  const { t } = useTranslation();
  const [standalone, setStandalone] = useState(false);
  const usePackage = !!code && !(installer && standalone);
  return (
    <div className="flex flex-col gap-2 text-[var(--color-text-secondary)]">
      {code && installer && (
        <div className="flex flex-wrap gap-1">
          <Button type="button" variant={usePackage ? 'outline' : 'ghost'} size="sm" aria-pressed={usePackage} onClick={() => setStandalone(false)}>
            {t('computer.ssh.apt')}
          </Button>
          <Button type="button" variant={!usePackage ? 'outline' : 'ghost'} size="sm" aria-pressed={!usePackage} onClick={() => setStandalone(true)}>
            {t('computer.ssh.standalone')}
          </Button>
        </div>
      )}
      {usePackage ? <>
        <p>{t('computer.ssh.aptIntro')}</p>
        <InstallPackage />
        <details className="space-y-2">
          <summary className="cursor-pointer font-medium">{t('computer.ssh.restrictedNetwork')}</summary>
          <p>
            {t('computer.ssh.restrictedInstall')}{' '}
            <a
              className="inline-block underline underline-offset-2"
              href="https://github.com/ginlix-ai/langalpha/blob/main/helper/linux.md#private-ubuntu-2204-installation-kit"
              target="_blank"
              rel="noopener noreferrer"
            >
              {t('computer.ssh.restrictedInstructions')}
            </a>
          </p>
          <p>{t('computer.ssh.restrictedConnect')}</p>
        </details>
        <p>{t('computer.ssh.connectPackage')}</p>
        <CopyBox text="langalpha-helper connect" label={t('computer.ssh.connectCommand')} />
        <p>{t('computer.ssh.pastePairing')}</p>
        <CopyBox key={url} sensitive text={url} label={t('computer.ssh.pairingUrl')} />
        <span>{t('computer.ssh.pairingCode')} <code className="select-all font-semibold text-[var(--color-text-primary)]">{code}</code></span>
        {failed && <>
          <p>{t('computer.ssh.retryLink')}</p>
          <Button type="button" size="sm" variant="outline" className="self-start" disabled={busy} onClick={onRefresh}>
            {t('computer.ssh.newLink')}
          </Button>
        </>}
      </> : installer && <>
        <p>{t('computer.ssh.linuxIntro')}</p>
        <CopyBox text={installer.command} label={t('computer.ssh.commandLabel')} />
        <details className="[overflow-wrap:anywhere]">
          <summary className="cursor-pointer">{t('computer.ssh.linuxSources')}</summary>
          <p className="mt-1">{t('computer.ssh.linuxSourceHelp')}</p>
        </details>
        <a href={installer.scriptUrl} target="_blank" rel="noopener noreferrer"
          className="self-start underline underline-offset-2">{t('computer.ssh.viewScript')}</a>
        {failed && <p>{t('computer.ssh.pairRerun')}</p>}
      </>}
    </div>
  );
}
