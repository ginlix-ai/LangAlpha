import { CircleCheck, CircleAlert, ClipboardCheck } from 'lucide-react';
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { apiErrorObject } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { useCheckComputerRuntime, useRepairComputerRuntime, useTurnOnAutomaticStart } from '../hooks/useComputerRuntime';
import { useBrowserInstallation } from '../hooks/useBrowserInstallation';
import { BrowserInstallRow, EnableBrowser } from './BrowserInstallRow';
import { CheckIcon } from './CheckIcon';

export function RuntimeHealth({ id, overview, onReview, browserEnabled, browserPage = false, windows = false }: {
  /** A Windows PC, whose Linux environment Windows has to keep running. */
  windows?: boolean;
  /** Undefined on a computer that is not running. */
  browserEnabled?: boolean; browserPage?: boolean;
  id: string; overview?: boolean; onReview?: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [confirm, setConfirm] = useState(false);
  const check = useCheckComputerRuntime(id);
  const repair = useRepairComputerRuntime(id);
  const automatic = useTurnOnAutomaticStart(id);
  const result = check.data;
  const showBrowser = browserEnabled && (browserPage || (!overview && result?.python && result.files));
  const browser = useBrowserInstallation(id, !!showBrowser, check.mutate);
  const busy = check.isPending || repair.isPending || automatic.isPending || browser.busy;
  const passed = t('computers:computer.ssh.checkPassed');
  const skipped = t('computers:computer.ssh.checkSkipped');
  const startOff = windows && result?.automatic_start === false;
  // A null is a part that could not be checked, which is no problem to fix.
  const checks: Array<{ label: string; ok: boolean | null; failed?: string }> | undefined = result && [
    { label: t('computers:computer.ssh.checkConnection'), ok: true },
    ...(windows ? [{
      label: t('computers:computer.ssh.checkStart'), ok: result.automatic_start ?? null, failed: t('computers:computer.ssh.checkTurnedOff'),
    }] : []),
    { label: t('computers:computer.ssh.checkPython'), ok: result.python },
    { label: t('computers:computer.ssh.checkPackages'), ok: result.python ? result.packages : null },
    { label: t('computers:computer.ssh.checkTools'), ok: result.tools },
    { label: t('computers:computer.ssh.checkFiles'), ok: result.python ? result.files : null },
  ];
  const problems = checks?.filter(({ ok }) => ok === false).length ?? 0;
  const needsRepair = problems > (startOff ? 1 : 0);
  const checkedAt = t('computers:computer.page.checked', {
    time: new Date(check.submittedAt).toLocaleTimeString(locale, { hour: 'numeric', minute: '2-digit' }),
  });
  // Only a repair restarts the workspaces, so only that is confirmed first. It
  // cuts the connection the other fix goes through, so it comes second.
  const repairAll = async () => {
    if (startOff) await automatic.mutateAsync().catch(() => {});
    void check.reset();
    repair.mutate(undefined, { onSuccess: () => setConfirm(false) });
  };
  if (browserPage) {
    return browserEnabled && <dl className="text-sm"><BrowserInstallRow browser={browser} /></dl>;
  }
  if (overview) {
    const healthy = !!result && !problems;
    const Icon = healthy ? CircleCheck : result || check.isError ? CircleAlert : ClipboardCheck;
    const label = !result ? t('computers:computer.page.installation')
      : healthy ? t('computers:computer.page.healthy') : result.python ? t('computers:computer.page.problems', { count: problems }) : t('computers:computer.page.pythonRepair');
    return (
      <div className="computer-check">
        <Icon size={18} style={{ color: healthy ? 'var(--color-success)' : result || check.isError ? 'var(--color-warning)' : undefined }} />
        <div aria-live="polite">
          <strong>{label}</strong>
          <p>{check.isError ? t('computers:computer.ssh.checkFailed') : result
            ? checkedAt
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
          <div className="mb-2 flex flex-wrap items-center justify-between gap-3">
            <div>
              <strong className="font-medium">
                {problems ? t('computers:computer.page.problems', { count: problems }) : t('computers:computer.page.healthy')}
              </strong>
              <p className="text-[13px]" style={{ color: 'var(--color-text-secondary)' }}>{checkedAt}</p>
            </div>
            {problems > 0 && !confirm && (
              <Button size="sm" disabled={busy} onClick={() => (needsRepair ? setConfirm(true) : automatic.mutate())}>
                {automatic.isPending ? t('computers:computer.page.fixing') : t('computers:computer.page.fix', { count: problems })}
              </Button>
            )}
          </div>
        )}
        {checks && result && (
          <dl className="flex flex-col">
            {checks.map(({ label, ok, failed }) => (
              <div key={label} className="flex flex-wrap justify-between gap-x-2">
                <dt className="flex items-center gap-2" style={{ color: 'var(--color-text-secondary)' }}><CheckIcon ok={ok} />{label}</dt>
                <dd style={ok === false ? { fontWeight: 600 } : undefined}>{ok ? passed : ok === null ? skipped : failed ?? t('computers:computer.ssh.checkProblem')}</dd>
              </div>
            ))}
            {showBrowser ? <BrowserInstallRow browser={browser} disabled={confirm || busy} checked={result.browser} /> : (
              <div className="flex flex-wrap items-center justify-between gap-2">
                <dt className="flex items-center gap-2" style={{ color: 'var(--color-text-secondary)' }}>
                  <CheckIcon ok={result.browser || null} />{t('computers:computer.ssh.checkBrowser')}
                </dt>
                <dd>{!result.python || !result.files ? skipped : result.browser ? passed : t('computers:computer.page.notInstalled')}</dd>
                {browserEnabled === false && result.python && result.files && <EnableBrowser />}
              </div>
            )}
          </dl>
        )}
        {check.isError && <p role="alert">{t('computers:computer.ssh.checkFailed')}</p>}
        {automatic.isError && <p role="alert">{t('computers:computer.page.startFailed')}</p>}
        {repair.isError && <p role="alert">{apiErrorObject(repair.error)?.code === 'busy'
          ? t('computers:computer.ssh.upgradeBusy') : t('computers:computer.ssh.repairFailed')}</p>}
      </div>
      {confirm && <p>{t('computers:computer.ssh.repairHint')}</p>}
      <div className="flex flex-wrap gap-2">
        {confirm ? (
          <>
            <Button size="sm" disabled={busy} onClick={() => void repairAll()}>
              {t(repair.isPending ? 'computers:computer.ssh.repairing' : 'computers:computer.ssh.repairConfirm')}
            </Button>
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => setConfirm(false)}>
              {t('computers:computer.ssh.repairCancel')}
            </Button>
          </>
        ) : (
          <>
            <Button size="sm" variant="outline" disabled={busy} onClick={() => { repair.reset(); automatic.reset(); check.mutate(); }}>
              {t(check.isPending ? 'computers:computer.ssh.checkingRuntime' : 'computers:computer.ssh.checkRuntime')}
            </Button>
            {!needsRepair && (
              <Button size="sm" variant="ghost" disabled={busy} onClick={() => setConfirm(true)}>
                {t('computers:computer.ssh.repairRuntime')}
              </Button>
            )}
          </>
        )}
      </div>
    </div>
  );
}
