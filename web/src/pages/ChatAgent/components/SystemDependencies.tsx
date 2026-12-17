import { useQuery } from '@tanstack/react-query';
import { ChevronRight } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { queryKeys } from '@/lib/queryKeys';
import { getSystemDependencies, type SystemProgram } from '../utils/api/computers';
import { CopyBox } from './CopyBox';

// Only local constants can become part of a command a user might paste as root.
const packages = {
  curl: 'curl', tar: 'tar', unzip: 'unzip', git: 'git', make: 'make',
  Xvfb: 'xvfb', ffmpeg: 'ffmpeg', pdftotext: 'poppler-utils',
} satisfies Record<SystemProgram['name'], string>;

function Tool({ item, apt }: { item: SystemProgram; apt: boolean }) {
  const { t } = useTranslation();
  const { name, status, path } = item;
  const install = apt && status === 'missing' && Object.hasOwn(packages, name);
  const expandable = !!path || install;
  const row = <>
    <span className="min-w-0">
      <strong className="block font-medium">{name}</strong>
      <span className="text-[13px] text-[var(--color-text-secondary)]">{t(`computer.dependencies.${name}`)}</span>
    </span>
    <span className="inline-flex items-center gap-1 text-[13px]" style={{
      color: status === 'failed' ? 'var(--color-icon-danger)' : 'var(--color-text-secondary)',
    }}>
      {t(`computer.dependencies.${status}`)}
      {expandable && <ChevronRight size={14} className="shrink-0 group-open:rotate-90" />}
    </span>
  </>;
  const layout = 'flex items-center justify-between gap-3 py-3';
  if (!expandable) return <div className={layout}>{row}</div>;
  return (
    <details className="group">
      <summary className={`${layout} cursor-pointer list-none`}>{row}</summary>
      <div className="space-y-2 pb-3 text-[13px] text-[var(--color-text-secondary)]">
        {path && <code className="block break-all">{path}</code>}
        {item.package && <p className="break-all">{item.package} {item.version}</p>}
        {name === 'Xvfb' && status === 'failed' && <p>{t('computer.dependencies.headless')}</p>}
        {install && <>
          <p>{t('computer.dependencies.install')}</p>
          <CopyBox text={`sudo apt install ${packages[name]}`} label={t('computer.dependencies.copy', { name })} />
        </>}
      </div>
    </details>
  );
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
          {query.isFetching ? t('computer.dependencies.checking')
            : query.isError ? t('computer.dependencies.loadError')
            : data ? t('computer.dependencies.scope', { version: data.helper_version })
            : t('computer.dependencies.older')}
        </p>
        <Button type="button" size="sm" variant="outline" onClick={() => query.refetch()} disabled={query.isFetching}>
          {t('computer.dependencies.check')}
        </Button>
      </div>
      {data && !query.isError && (['base', 'extras'] as const).map(group => {
        const items = data.programs.filter(item => (item.name === 'curl' || item.name === 'tar') === (group === 'base'));
        return items.length > 0 && <div key={group}>
          <h3 className="text-[13px] font-medium text-[var(--color-text-secondary)]">{t(`computer.dependencies.${group}`)}</h3>
          <div className="divide-y divide-[var(--color-border-muted)]">
            {items.map(item => <Tool key={item.name} item={item} apt={data.apt} />)}
          </div>
        </div>;
      })}
    </section>
  );
}
