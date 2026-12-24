import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { ChevronRight } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { CheckboxChoice } from '@/components/ui/choice';
import { queryKeys } from '@/lib/queryKeys';
import { getSystemDependencies, type SystemInventory, type SystemProgram } from '../utils/api/computers';
import { checkHelperPolicy } from './helperApt';
import { AdoptHelper } from './LinuxHelperSetup';
import { CopyBox } from './CopyBox';

// Only local constants can become part of a command a user might paste as root.
const packages = {
  curl: 'curl', tar: 'tar', unzip: 'unzip', git: 'git', make: 'make',
  Xvfb: 'xvfb', ffmpeg: 'ffmpeg', pdftotext: 'poppler-utils',
} satisfies Record<SystemProgram['name'], string>;

function Tool({ item, select, checked }: {
  item: SystemProgram; select?: (value: boolean) => void; checked: boolean;
}) {
  const { t } = useTranslation();
  const { name, status, path } = item;
  const row = <>
    <span className="min-w-0 flex-1">
      <strong className="block font-medium">{name}</strong>
      <span className="text-[13px] text-[var(--color-text-secondary)]">{t(`computers:computer.dependencies.${name}`)}</span>
    </span>
    <span className="inline-flex items-center gap-1 text-[13px]" style={{
      color: status === 'failed' ? 'var(--color-icon-danger)' : 'var(--color-text-secondary)',
    }}>
      {t(`computers:computer.dependencies.${status}`)}
      {path && <ChevronRight size={14} className="shrink-0 group-open:rotate-90" />}
    </span>
  </>;
  const layout = 'flex items-center gap-3 py-3';
  if (select) return <CheckboxChoice className={layout} checked={checked} onCheckedChange={select}>{row}</CheckboxChoice>;
  if (!path) return <div className={layout}>{row}</div>;
  return (
    <details className="group">
      <summary className={`${layout} cursor-pointer list-none`}>{row}</summary>
      <div className="space-y-2 pb-3 text-[13px] text-[var(--color-text-secondary)]">
        <code className="block break-all">{path}</code>
        {item.package && <p className="break-all">{item.package} {item.version}</p>}
        {status === 'failed' && <p>{t(name === 'Xvfb' ? 'computers:computer.dependencies.headless' : 'computers:computer.dependencies.failedHelp')}</p>}
      </div>
    </details>
  );
}

function Inventory({ data }: { data: SystemInventory }) {
  const { t } = useTranslation();
  const [chosen, setChosen] = useState<SystemProgram['name'][]>([]);
  const [review, setReview] = useState(false);
  const missing = data.programs.filter(item => item.status === 'missing' && Object.hasOwn(packages, item.name));
  const selected = missing.filter(item => chosen.includes(item.name)).map(item => packages[item.name]);
  const canInstall = data.apt && missing.length > 0;
  const toggle = (name: SystemProgram['name'], checked: boolean) => {
    setReview(false);
    setChosen(prev => checked ? [...prev, name] : prev.filter(value => value !== name));
  };
  return <>
    {missing.length > 0 && <p className="computer-detail-copy">
      {t(data.apt ? 'computers:computer.dependencies.select' : 'computers:computer.dependencies.noApt')}
    </p>}
    {(['base', 'extras'] as const).map(group => {
      const items = data.programs.filter(item => (item.name === 'curl' || item.name === 'tar') === (group === 'base'));
      return items.length > 0 && <div key={group}>
        <h3 className="text-[13px] font-medium text-[var(--color-text-secondary)]">{t(`computers:computer.dependencies.${group}`)}</h3>
        <div className="divide-y divide-[var(--color-border-muted)]">
          {items.map(item => (
            <Tool key={item.name} item={item} checked={chosen.includes(item.name)}
              select={canInstall && missing.includes(item) ? checked => toggle(item.name, checked) : undefined} />
          ))}
        </div>
      </div>;
    })}
    {canInstall && (
      <div className="space-y-2">
        <Button type="button" size="sm" disabled={!selected.length} aria-expanded={review} onClick={() => setReview(!review)}>
          {t('computers:computer.dependencies.review')}
        </Button>
        {review && selected.length > 0 && (
          <div className="space-y-2 text-[13px]">
            <p>{t('computers:computer.dependencies.install')}</p>
            <CopyBox text={`${checkHelperPolicy} && sudo apt-get install --reinstall ${selected.join(' ')}`} label={t('computers:computer.dependencies.copy')} />
          </div>
        )}
      </div>
    )}
    {data.apt && <AdoptHelper />}
  </>;
}

export function SystemDependencies({ id }: { id: string }) {
  const { t } = useTranslation();
  const query = useQuery({
    queryKey: queryKeys.computers.systemDependencies(id),
    queryFn: () => getSystemDependencies(id),
    retry: false,
    refetchOnWindowFocus: false,
    staleTime: 0,
  });
  const data = query.data;
  return (
    <section className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3 text-[13px] text-[var(--color-text-secondary)]">
        <p role={query.isError ? 'alert' : 'status'} className="min-w-0 flex-[1_1_220px]">
          {query.isFetching ? t('computers:computer.dependencies.checking')
            : query.isError ? t('computers:computer.dependencies.loadError')
            : data ? t('computers:computer.dependencies.scope', { version: data.helper_version })
            : t('computers:computer.dependencies.older')}
        </p>
        <Button type="button" size="sm" variant="outline" onClick={() => query.refetch()} disabled={query.isFetching}>
          {t('computers:computer.dependencies.check')}
        </Button>
      </div>
      {data && !query.isError && !query.isFetching && <Inventory key={id} data={data} />}
    </section>
  );
}
