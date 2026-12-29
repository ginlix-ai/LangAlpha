import { LoaderCircle } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { isFeatureEnabled, useFeatures, useSetFeatureOverride } from '@/hooks/useFeatures';
import { CheckIcon } from './CheckIcon';
import { BROWSER_FEATURE } from '../hooks/useBrowserHere';
import type { useBrowserInstallation } from '../hooks/useBrowserInstallation';

export function BrowserInstallRow({ browser, checked, disabled }: {
  browser: ReturnType<typeof useBrowserInstallation>; checked?: boolean; disabled?: boolean;
}) {
  const { t } = useTranslation();
  const state = browser.state ?? (checked === undefined ? undefined : checked ? 'ready' : 'missing');
  const recheck = state === 'unavailable' || state === 'unusable';
  const label = state === 'ready' ? t(checked === undefined ? 'computers:computer.page.browserInstalled' : 'computers:computer.ssh.checkPassed')
    : state === 'installing' ? t('computers:computer.page.installingBrowser')
    : state === 'unusable' ? t('computers:computer.page.browserUnusable')
    : state === 'unavailable' ? t('computers:computer.ssh.checkProblem')
    : state === 'missing' ? t('computers:computer.page.notInstalled') : t('computers:computer.page.checkingBrowser');
  return (
    <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-2">
      <dt className="flex items-center gap-2" style={{ color: 'var(--color-text-secondary)' }}>
        {checked !== undefined && <CheckIcon ok={state === 'ready' || (recheck ? false : null)} />}
        {t('computers:computer.ssh.checkBrowser')}
      </dt>
      <dd className="flex flex-wrap items-center gap-3">
        <span className="flex items-center gap-2" role="status">
          {browser.busy && <LoaderCircle size={15} className="animate-spin" aria-hidden />}
          {label}
        </span>
        {(state === 'missing' || recheck) && (
          <Button size="sm" variant="outline" disabled={disabled || !browser.state}
            onClick={recheck ? browser.recheck : browser.start}>
            {t(recheck ? 'computers:computer.page.recheckBrowser' : browser.failed ? 'computers:computer.page.retryBrowser' : 'computers:computer.page.installBrowser')}
          </Button>
        )}
      </dd>
      {(state === 'missing' || recheck) && (
        <dd className="basis-full text-[13px] leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}
          role={recheck || browser.failed ? 'alert' : undefined}>
          {t(state === 'unusable' ? 'computers:computer.page.browserLibraries' : state === 'unavailable' ? 'computers:computer.page.browserUnavailable'
            : browser.failed ? 'computers:computer.page.browserFailed' : 'computers:computer.page.browserDownload')}
        </dd>
      )}
    </div>
  );
}

export function EnableBrowser() {
  const { t } = useTranslation();
  const { data } = useFeatures();
  const enable = useSetFeatureOverride();
  const feature = data?.find(item => item.key === BROWSER_FEATURE);
  if (!feature || feature.enabled || feature.set_by_organization
    || (feature.gate !== 'opt_in' && feature.gate !== 'opt_out')
    || feature.requires?.some(key => !isFeatureEnabled(data, key))) return null;
  return (
    <dd className="flex basis-full flex-wrap items-center justify-between gap-2">
      <span className="flex-1 basis-52 text-[13px]" style={{ color: 'var(--color-text-secondary)' }}>
        {t('computers:computer.page.browserOptIn')}
      </span>
      <Button size="sm" variant="outline" disabled={enable.isPending}
        onClick={() => enable.mutate({ key: BROWSER_FEATURE, enabled: true })}>
        {t('computers:computer.page.enableBrowser')}
      </Button>
      {enable.isError && <span role="alert">{t('computers:computer.page.browserEnableFailed')}</span>}
    </dd>
  );
}
