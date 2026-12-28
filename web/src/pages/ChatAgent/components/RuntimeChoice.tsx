import { useId } from 'react';
import { useSetComputerRuntime } from '../hooks/useComputerRuntime';
import { useTranslation } from 'react-i18next';
import { CheckboxChoice } from '@/components/ui/choice';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes } from '@/lib/format';
import type { Computer, RuntimeEstimate, SshRuntimeChoice } from '@/types/api';

const MIB = 1024 ** 2;
/** What a first setup downloads, for a machine that could not say. */
const TYPICAL_BYTES = { full: 520 * MIB, minimal: 75 * MIB };
/** Less than this is not worth a choice while adding a computer. */
const WORTH_REUSING = 25 * MIB;

export function RuntimeChoice({ value, onChange, disabled, estimate, diskFree, settings = false }: {
  /** What the machine would download, with and without what it already has. */
  estimate?: RuntimeEstimate | null;
  diskFree?: number | null;
  value: SshRuntimeChoice;
  onChange: (value: SshRuntimeChoice) => void;
  disabled: boolean;
  /** In a computer's settings, where reuse is always on offer and explained. */
  settings?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const size = (bytes: number) => formatBytes(bytes, locale);
  const selected = estimate?.[value.runtime_profile];
  const bytes = selected
    ? selected[value.reuse_dependencies ? 'reuse_bytes' : 'download_bytes']
    : TYPICAL_BYTES[value.runtime_profile];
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
      <p style={{ color: 'var(--color-text-secondary)' }} aria-live="polite">
        {value.runtime_profile === 'full'
          ? t('computer.ssh.fullTools', 'Data analysis, document and browser tools.')
          : t('computer.ssh.minimalTools', 'Basic Python only. You can switch to Full later.')}
        {' '}
        {bytes === 0
          ? t('computer.ssh.alreadyHere', 'Already on this computer.')
          : t('computer.ssh.aboutSize', 'About {{size}}.', { size: size(bytes) })}
      </p>
      {estimate && bytes > 0 && diskFree != null && diskFree < 3 * 1024 ** 3 && value.runtime_profile === 'full' && (
        <p>{t('computer.ssh.preferMinimal', 'Disk space is low. Consider Minimal and leave room for installation.')}</p>
      )}
      {/* Ticked, it stays to be unticked, whatever the other size would save. */}
      {(settings || savings >= WORTH_REUSING || value.reuse_dependencies) && (
        <CheckboxChoice
          checked={value.reuse_dependencies}
          onCheckedChange={(reuse_dependencies) => onChange({ ...value, reuse_dependencies })}
          disabled={disabled}
          aria-describedby={settings ? hint : undefined}
          className="items-center gap-2 text-xs"
        >
          {savings > 0
            ? t('computer.ssh.reuseSaves', 'Use Python and packages already on this computer (saves about {{size}})', { size: size(savings) })
            : t('computer.ssh.reuse', 'Use Python and packages already on this computer')}
        </CheckboxChoice>
      )}
      {settings && (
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
        disabled={save.isPending} settings />
      {!!computer.ssh.runtime_options?.length && <p className="computer-detail-copy">
        {t('computer.options.custom')} · {computer.ssh.runtime_options.map(key => t(`computer.options.${key}`)).join(' · ')}
      </p>}
      <p className="computer-detail-copy">{t('computer.ssh.nextStart')}</p>
      {save.isError && <p role="alert">{t('computer.ssh.saveFailed')}</p>}
    </section>
  );
}
