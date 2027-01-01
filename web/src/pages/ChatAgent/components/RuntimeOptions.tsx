import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Check } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { FoldArrow } from '@/components/ui/fold-arrow';
import { CheckboxChoice } from '@/components/ui/choice';
import { useLocale } from '@/hooks/useLocale';
import { formatBytes } from '@/lib/format';
import type { Computer } from '@/types/api';
import { useRuntimeDetails, useRuntimePreview, useUpgradeComputerRuntime } from '../hooks/useComputerRuntime';
import type { RuntimeDetails } from '../utils/api/computers';
import { UpgradeAction } from './RuntimeUpgrade';
import './runtimeOptions.css';

function InstallReport({ details, reuse }: { details: RuntimeDetails; reuse: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { receipt, managed, binary, executable, chrome } = details;
  const reused = receipt?.packages.filter(pkg => pkg.source) ?? [];
  const downloaded = receipt?.packages.filter(pkg => !pkg.source) ?? [];
  const skipped = receipt?.packages.filter(pkg => pkg.rejected) ?? [];
  const groups = { skipped, reused, downloaded };
  return (
    <details className="runtime-report">
      <summary>
        <span>Python {details.version} · {t(managed ? 'computer.options.managed' : 'computer.options.system')}</span>
        <span className="inline-flex items-center gap-1">{t('computer.options.sources')}<FoldArrow open="details" /></span>
      </summary>
      <dl>
        <dt>{t('computer.options.binary')}</dt>
        <dd><code>{binary}</code>
          {managed && reuse && !details.system_available && <p>{t('computer.options.noSystem')}</p>}
        </dd>
        <dt>{t('computer.options.environment')}</dt>
        <dd><code>{executable}</code></dd>
        {chrome && <><dt>{t('computers:computer.page.browser')}</dt><dd><code>{chrome}</code></dd></>}
      </dl>
      {receipt ? <>
        <p>{t('computer.options.saved', { saved: formatBytes(receipt.saved, locale), size: formatBytes(receipt.downloaded, locale) })}</p>
        {Object.entries(groups).map(([group, packages]) => packages.length > 0 && (
          <details key={group}>
            <summary>{t(`computer.options.${group}`, { total: packages.length })}</summary>
            {group === 'skipped' && <p>{t('computer.options.mismatch')}</p>}
            <ul>{packages.map(pkg => (
              <li key={pkg.name}>{pkg.name} {pkg.version}
                <code>{group === 'skipped' ? pkg.rejected : pkg.source}</code>
              </li>
            ))}</ul>
          </details>
        ))}
      </> : <p>{t('computer.options.noReceipt')}</p>}
    </details>
  );
}

const normalized = (name: string) => name.toLowerCase().replace(/[-_.]+/g, '-');

function PackageDetails({ title, names, installed, missing }: {
  title: string;
  names: string[];
  installed: Map<string, string>;
  missing: string[];
}) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const id = useId();
  const ready = open ? names.filter(name => installed.has(normalized(name))) : [];
  const status = missing.length ? t('computer.options.missing', { total: missing.length }) : t('computers:computer.page.browserInstalled');
  return <>
    <button type="button" className="runtime-toggle tap-target" aria-expanded={open} aria-controls={id}
      onClick={() => setOpen(!open)}>
      <span className="sr-only">{title} · </span>{status}
      <FoldArrow open={open} />
    </button>
    <div id={id} className="runtime-packages" hidden={!open}>
      {open && !!missing.length && <>
        <h4>{t('computers:computer.page.notInstalled')} · {missing.length}</h4>
        <ul>{missing.map(name => <li key={name}>{name}</li>)}</ul>
      </>}
      {!!ready.length && <>
        <h4>{t('computers:computer.page.browserInstalled')} · {ready.length}</h4>
        <ul className="runtime-versions">{ready.map(name => (
          <li key={name}>{name} <span>{installed.get(normalized(name))}</span></li>
        ))}</ul>
      </>}
    </div>
  </>;
}

function PackageOptions({ computer, details }: { computer: Computer; details: RuntimeDetails }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const [selected, setSelected] = useState<string[]>([]);
  const preview = useRuntimePreview(computer.computer_id);
  const upgrade = useUpgradeComputerRuntime(computer.computer_id);
  const full = computer.ssh?.runtime_profile === 'full';
  const current = computer.ssh?.runtime_options ?? [];
  const keys = Object.keys(details.options);
  const available = keys.filter(key => !full && !current.includes(key));
  const installed = new Map(Object.entries(details.installed).map(([name, version]) => [normalized(name), version]));
  const all = selected.length === available.length;
  const missing = (key: string) => details.options[key].filter(name => !installed.has(normalized(name)));
  const additions = selected.flatMap(missing);
  const total = new Set(additions).size;
  const busy = preview.isPending || upgrade.isPending;
  function select(value: string[]) {
    preview.reset();
    upgrade.reset();
    setSelected(value);
  }
  return (
    <section className="computer-upgrade runtime-options">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3>{t('computer.options.heading')}</h3>
        {!!available.length && <Button size="sm" variant="ghost" disabled={busy} onClick={() => select(all ? [] : available)}>
          {t(all ? 'computer.options.clear' : 'computer.options.all')}
        </Button>}
      </div>
      <p className="computer-detail-copy">{t(full ? 'computer.options.fullHint' : 'computer.options.hint')}</p>
      {keys.map(key => {
        const owned = !available.includes(key);
        const absent = missing(key);
        const title = <span className="flex min-w-0 flex-col gap-0.5">
          <span>{t(`computer.options.${key}`)}</span>
          <small>{t(`computer.options.${key}Hint`)}</small>
        </span>;
        return (
          <div key={key} className="runtime-group">
            {owned ? <div className="flex items-center gap-3">
              <Check className="shrink-0" size={14} color={absent.length ? 'var(--color-warning)' : 'var(--color-success)'} />{title}
            </div> : <CheckboxChoice className="items-center gap-3" checked={selected.includes(key)} disabled={busy}
              onCheckedChange={on => select(on ? [...selected, key] : selected.filter(k => k !== key))}>
              {title}
            </CheckboxChoice>}
            <PackageDetails title={t(`computer.options.${key}`)} names={details.options[key]}
              installed={installed} missing={absent} />
          </div>
        );
      })}
      {!!available.length && <div className="runtime-confirm">
        {!!selected.length && <p aria-live="polite">{t('computer.options.count', { total, shared: additions.length - total })}</p>}
        {preview.data ? <>
          <strong>{t('computer.options.estimate', { size: formatBytes(preview.data.download_bytes, locale) })}</strong>
          <p>{t(preview.data.estimated ? 'computer.options.matches' : 'computer.options.unknown', { total: preview.data.reused })}
            {' '}{t(preview.data.system_python ? 'computer.options.useSystem' : 'computer.options.useManaged')}</p>
          <p>{t('computer.options.restart')}</p>
          <Button size="sm" disabled={busy} onClick={() => upgrade.mutate(preview.variables)}>
            {t(upgrade.isPending ? 'computer.options.preparing' : all ? 'computers:computer.ssh.upgradeFull' : 'computer.options.confirm')}
          </Button>
        </> : <Button size="sm" disabled={busy || !selected.length}
          onClick={() => preview.mutate(all ? [] : [...current, ...selected])}>
          {t(preview.isPending ? 'computer.options.estimating' : 'computer.options.review')}
        </Button>}
        {preview.isError && <p role="alert">{t('computer.options.previewFailed')}</p>}
        {upgrade.isError && <p role="alert">{t('computers:computer.ssh.upgradeFailed')}</p>}
      </div>}
    </section>
  );
}

export function RuntimeOptions({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  const query = useRuntimeDetails(computer.computer_id);
  if (query.isPending) return <p className="computer-detail-copy" role="status">{t('computer.options.loading')}</p>;
  if (query.isError) return <p className="computer-detail-copy" role="alert">
    {t('computer.options.loadFailed')} <Button size="sm" variant="outline" onClick={() => query.refetch()}>{t('computers:computer.page.retryBrowser')}</Button>
  </p>;
  return <>
    {query.data && <InstallReport details={query.data} reuse={!!computer.ssh?.reuse_dependencies} />}
    {query.data && Object.keys(query.data.options).length
      ? <PackageOptions details={query.data} computer={computer} />
      : computer.ssh?.runtime_profile === 'minimal' && <section className="computer-upgrade">
        <h3>{t('computers:computer.page.fullHeading')}</h3>
        <p className="computer-detail-copy">{t('computers:computer.page.fullHint')}</p>
        <UpgradeAction computer={computer} />
      </section>}
  </>;
}
