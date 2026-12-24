import { CircleCheck, CircleAlert, ClipboardCheck } from 'lucide-react';
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { apiErrorObject } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { useCheckComputerRuntime, useRepairComputerRuntime } from '../hooks/useComputerRuntime';
import { useBrowserInstallation } from '../hooks/useBrowserInstallation';
import { BrowserInstallRow, EnableBrowser } from './BrowserInstallRow';

export function RuntimeHealth({ id, overview, onReview, browserEnabled, browserPage = false }: {
  /** Undefined on a computer that is not running. */
  browserEnabled?: boolean; browserPage?: boolean;
  id: string; overview?: boolean; onReview?: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [confirm, setConfirm] = useState(false);
  const check = useCheckComputerRuntime(id);
  const repair = useRepairComputerRuntime(id);
  const result = check.data;
  const showBrowser = browserEnabled && (browserPage || (!overview && result?.python && result.files));
  const browser = useBrowserInstallation(id, !!showBrowser, check.mutate);
  const busy = check.isPending || repair.isPending || browser.busy;
  const passed = t('computers:computer.ssh.checkPassed');
  const failed = t('computers:computer.ssh.checkProblem');
  const skipped = t('computers:computer.ssh.checkSkipped');
  const checks = result && [
    [t('computers:computer.ssh.checkConnection'), passed],
    [t('computers:computer.ssh.checkPython'), result.python ? passed : failed],
    [t('computers:computer.ssh.checkPackages'), !result.python ? skipped : result.packages ? passed : failed],
    [t('computers:computer.ssh.checkTools'), result.tools ? passed : failed],
    [t('computers:computer.ssh.checkFiles'), !result.python ? skipped : result.files ? passed : failed],
  ];
  if (browserPage) {
    return browserEnabled && <dl className="text-sm"><BrowserInstallRow browser={browser} /></dl>;
  }
  if (overview) {
    const healthy = result?.python && result.packages && result.files && result.tools;
    const Icon = healthy ? CircleCheck : result || check.isError ? CircleAlert : ClipboardCheck;
    const label = !result ? t('computers:computer.page.installation')
      : healthy ? t('computers:computer.page.healthy') : t(result.python ? 'computers:computer.page.repair' : 'computers:computer.page.pythonRepair');
    return (
      <div className="computer-check">
        <Icon size={18} style={{ color: healthy ? 'var(--color-success)' : result || check.isError ? 'var(--color-warning)' : undefined }} />
        <div aria-live="polite">
          <strong>{label}</strong>
          <p>{check.isError ? t('computers:computer.ssh.checkFailed') : result
            ? t('computers:computer.page.checked', { time: new Date(check.submittedAt).toLocaleTimeString(locale, { hour: 'numeric', minute: '2-digit' }) })
            : t('computers:computer.page.checkHint')}</p>
        </div>
        {result || check.isError ? (
          <Button size="sm" variant="outline" data-open="check" onClick={() => { setConfirm(false); onReview?.(); }}>
            {t(healthy ? 'computers:computer.page.results' : 'computers:computer.page.review')}
          </Button>
        ) : (
          <Button size="sm" variant="outline" data-open="check" disabled={busy} onClick={() => check.mutate()}>
            {t(check.isPending ? 'computers:computer.ssh.checkingRuntime' : 'computers:computer.ssh.checkRuntime')}
          </Button>
        )}
      </div>
    );
  }
  return (
    <div className="computer-check-report flex flex-col gap-4 text-sm">
      <div aria-live="polite">
        {!checks && !check.isError && !repair.isError && !confirm && (
          <p>{t(check.isPending ? 'computers:computer.ssh.checkingRuntime' : 'computers:computer.page.checkHint')}</p>
        )}
        {checks && (
          <dl className="flex flex-col">
            {checks.map(([label, value]) => (
              <div key={label} className="flex flex-wrap justify-between gap-x-2">
                <dt style={{ color: 'var(--color-text-secondary)' }}>{label}</dt>
                <dd style={value === failed ? { color: 'var(--color-loss)', fontWeight: 600 } : undefined}>{value}</dd>
              </div>
            ))}
            {showBrowser ? <BrowserInstallRow browser={browser} disabled={confirm || busy} checked={result.browser} /> : (
              <div className="flex flex-wrap items-center justify-between gap-2">
                <dt style={{ color: 'var(--color-text-secondary)' }}>{t('computers:computer.ssh.checkBrowser')}</dt>
                <dd>{!result.python || !result.files ? skipped : result.browser ? passed : t('computers:computer.page.notInstalled')}</dd>
                {browserEnabled === false && result.python && result.files && <EnableBrowser />}
              </div>
            )}
          </dl>
        )}
        {check.isError && <p role="alert">{t('computers:computer.ssh.checkFailed')}</p>}
        {repair.isError && <p role="alert">{apiErrorObject(repair.error)?.code === 'busy'
          ? t('computers:computer.ssh.upgradeBusy') : t('computers:computer.ssh.repairFailed')}</p>}
      </div>
      {confirm && <p>{t('computers:computer.ssh.repairHint')}</p>}
      <div className="flex flex-wrap gap-2">
        {confirm ? (
          <>
            <Button size="sm" disabled={busy} onClick={() => {
              check.reset();
              repair.mutate(undefined, { onSuccess: () => setConfirm(false) });
            }}>
              {t(repair.isPending ? 'computers:computer.ssh.repairing' : 'computers:computer.ssh.repairConfirm')}
            </Button>
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => setConfirm(false)}>
              {t('computers:computer.ssh.repairCancel')}
            </Button>
          </>
        ) : (
          <>
            <Button size="sm" variant="outline" disabled={busy} onClick={() => { repair.reset(); check.mutate(); }}>
              {t(check.isPending ? 'computers:computer.ssh.checkingRuntime' : 'computers:computer.ssh.checkRuntime')}
            </Button>
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => setConfirm(true)}>
              {t('computers:computer.ssh.repairRuntime')}
            </Button>
          </>
        )}
      </div>
    </div>
  );
}
