import { useId } from 'react';
import { useSetComputerRuntime } from '../hooks/useComputerRuntime';
import { useTranslation } from 'react-i18next';
import { CheckboxChoice } from '@/components/ui/choice';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes } from '@/lib/format';
import type { Computer, RuntimeEstimate, SshRuntimeChoice } from '@/types/api';


export function RuntimeChoice({ value, onChange, disabled, estimate, diskFree }: {
  estimate?: RuntimeEstimate | null;
  diskFree?: number | null;
  value: SshRuntimeChoice;
  onChange: (value: SshRuntimeChoice) => void;
  disabled: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const size = (bytes: number) => formatBytes(bytes, locale);
  const selected = estimate?.[value.runtime_profile];
  const bytes = value.reuse_dependencies ? 'reuse_bytes' : 'download_bytes';
  const savings = selected ? selected.download_bytes - selected.reuse_bytes : 0;
  const label = useId();
  const hint = useId();
  return (
    <div className="flex flex-col gap-1.5 text-xs" style={{ color: 'var(--color-text-primary)' }}>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span id={label} className="font-medium">{t('computer.ssh.runtime', 'Python environment')}</span>
        <SegmentedControl<SshRuntimeChoice['runtime_profile']>
          labelledBy={label}
          size="compact"
          disabled={disabled}
          value={value.runtime_profile}
          onChange={(runtime_profile) => onChange({ ...value, runtime_profile })}
          options={[
            { value: 'full', label: t('computer.ssh.full', 'Full') },
            { value: 'minimal', label: t('computer.ssh.minimal', 'Minimal') },
          ]}
        />
      </div>
      <p style={{ color: 'var(--color-text-secondary)' }}>
        {value.runtime_profile === 'full'
          ? t('computer.ssh.fullTools', 'Includes data analysis, document and browser tools.')
          : t('computer.ssh.minimalTools', 'Basic Python tools. Switch to Full in computer details for pandas, document and browser tools.')}
      </p>
      {estimate && selected ? (
        <>
          <div className="flex flex-wrap justify-between gap-x-2 font-medium tabular-nums" aria-live="polite">
            <span>{t('computer.ssh.estimatedDownload', 'Estimated download')}</span>
            <span>{t('computer.ssh.compareDownloads', 'Full {{full}} · Minimal {{minimal}}', {
              full: size(estimate.full[bytes]), minimal: size(estimate.minimal[bytes]),
            })}</span>
          </div>
          {selected[bytes] === 0 ? (
            <p>{t('computer.ssh.alreadyHere', 'The files for this option appear to be available locally.')}</p>
          ) : diskFree != null && diskFree < 3 * 1024 ** 3 && value.runtime_profile === 'full' ? (
            <p>{t('computer.ssh.preferMinimal', 'Disk space is low. Consider Minimal and leave room for installation.')}</p>
          ) : null}
          {savings > 0 && (
            <p style={{ color: 'var(--color-text-secondary)' }}>
              {estimate.system_python && t('computer.ssh.pythonFound', 'System Python 3.12 detected. ')}
              {selected.matches > 0 && t('computer.ssh.localMatches', '{{matches}} package matches. ', { matches: selected.matches })}
              {savings >= 25 * 1024 ** 2 && !value.reuse_dependencies
                ? t('computer.ssh.recommendReuse', 'We recommend reuse to save about {{size}}.', { size: size(savings) })
                : t('computer.ssh.estimatedSavings', 'Estimated savings with reuse: {{size}}.', { size: size(savings) })}
            </p>
          )}
        </>
      ) : (
        <p style={{ color: 'var(--color-text-secondary)' }}>
          {t('computer.ssh.typicalSizes', 'Typical first download is 520 MiB for Full or 75 MiB for Minimal.')}
        </p>
      )}
      <CheckboxChoice
        checked={value.reuse_dependencies}
        onCheckedChange={(reuse_dependencies) => onChange({ ...value, reuse_dependencies })}
        disabled={disabled}
        aria-describedby={value.reuse_dependencies ? hint : undefined}
        className="items-center gap-2 text-xs"
      >
        {t('computer.ssh.reuse', 'Reuse Python and local packages')}
      </CheckboxChoice>
      {value.reuse_dependencies && (
        <p id={hint} className="[overflow-wrap:anywhere]" style={{ color: 'var(--color-text-secondary)' }}>
          {t('computer.ssh.reuseHint', 'Checks system Python, pip and uv caches, local environments and ~/.langalpha/wheels/. Only verified files are reused. Missing files download automatically.')}
        </p>
      )}
    </div>
  );
}

export function RuntimeSetting({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  const save = useSetComputerRuntime(computer.computer_id);
  if (!computer.ssh?.runtime_profile || computer.status === 'starting') return null;
  const { runtime_profile: profile, reuse_dependencies: reuse } = computer.ssh;
  if (computer.status !== 'stopped') {
    return (
      <>
        <dl className="computer-card-spec">
          <div>
            <dt>{t('computer.page.profile')}</dt>
            <dd>{t(computer.ssh.runtime_options?.length ? 'computer.options.custom' : profile === 'minimal' ? 'computer.ssh.minimal' : 'computer.ssh.full')}</dd>
          </div>
          <div>
            <dt>{t('computer.page.reuse')}</dt>
            <dd>{t(reuse ? 'computer.page.on' : 'computer.page.off')}</dd>
          </div>
        </dl>
        <p className="computer-detail-copy">
          {reuse && t('computer.page.reuseInfo')} {t('computer.ssh.stopFirst')}
        </p>
      </>
    );
  }
  return (
    <section className="computer-details-group">
      <RuntimeChoice value={{ runtime_profile: profile, reuse_dependencies: !!reuse }} onChange={save.mutate}
        disabled={save.isPending} />
      {!!computer.ssh.runtime_options?.length && <p className="computer-detail-copy">
        {t('computer.options.custom')} · {computer.ssh.runtime_options.map(key => t(`computer.options.${key}`)).join(' · ')}
      </p>}
      <p className="computer-detail-copy">{t('computer.ssh.nextStart')}</p>
      {save.isError && <p role="alert">{t('computer.ssh.saveFailed')}</p>}
    </section>
  );
}
