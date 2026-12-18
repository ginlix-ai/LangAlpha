import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { CopyBox } from './CopyBox';

// Pin the deb822 source (including its signing key) independently of the download.
const install = [
  'source_file=$(mktemp)',
  'curl -q -fsSL https://packages.langalpha.ai/apt/langalpha-helper.sources -o "$source_file"',
  'echo "9dfea6012ef1fec0e11acf33e546f4a99b054f04fc0f46b05ed9df370edcefaa  $source_file" | sha256sum -c -',
  'sudo install -m 644 "$source_file" /etc/apt/sources.list.d/langalpha-helper.sources',
  'rm "$source_file"',
  'sudo apt update',
  'sudo apt install langalpha-helper',
].join(' && ');

function InstallPackage() {
  const { t } = useTranslation();
  return (
    <details className="space-y-2">
      <summary className="cursor-pointer font-medium">{t('computer.ssh.installApt')}</summary>
      <p>{t('computer.ssh.aptScope')}</p>
      <CopyBox text={install} label={t('computer.ssh.aptCommand')} />
    </details>
  );
}

export function AdoptHelper() {
  const { t } = useTranslation();
  return (
    <details className="space-y-2 text-[13px] text-[var(--color-text-secondary)]">
      <summary className="cursor-pointer">{t('computer.ssh.migrate')}</summary>
      <p>{t('computer.ssh.adoptInfo')}</p>
      <InstallPackage />
      <CopyBox text="langalpha-helper adopt" label={t('computer.ssh.adoptCommand')} />
    </details>
  );
}

export function LinuxHelperSetup({ url, command, code, failed, busy, onRefresh }: {
  url: string;
  command: string | null;
  code: string | null;
  failed: boolean;
  busy: boolean;
  onRefresh: () => void;
}) {
  const { t } = useTranslation();
  const [standalone, setStandalone] = useState(false);
  const usePackage = !!code && !(command && standalone);
  return (
    <div className="flex flex-col gap-2 text-[var(--color-text-secondary)]">
      {code && command && (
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
      </> : command && <>
        <p>{t('computer.ssh.linuxIntro')}</p>
        <CopyBox text={command} label={t('computer.ssh.commandLabel')} />
        <details className="[overflow-wrap:anywhere]">
          <summary className="cursor-pointer">{t('computer.ssh.linuxSources')}</summary>
          <p className="mt-1">{t('computer.ssh.linuxSourceHelp')}</p>
        </details>
        <a href={url.replace(/\/script$/, '/linux-helper')} target="_blank" rel="noopener noreferrer"
          className="self-start underline underline-offset-2">{t('computer.ssh.viewScript')}</a>
        {failed && <p>{t('computer.ssh.pairRerun')}</p>}
      </>}
    </div>
  );
}
