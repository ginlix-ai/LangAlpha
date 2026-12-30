import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { CopyBox } from './CopyBox';
import { installHelper } from './helperApt';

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

/** Pairing the helper from APT, on a server that hosts no helper of its own to install. */
export function LinuxHelperSetup({ url, code, failed, busy, onRefresh }: {
  url: string;
  code: string;
  failed: boolean;
  busy: boolean;
  onRefresh: () => void;
}) {
  const { t } = useTranslation();
  return (
    <div className="flex flex-col gap-2 text-[var(--color-text-secondary)]">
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
    </div>
  );
}
