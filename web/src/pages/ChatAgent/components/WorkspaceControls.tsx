import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { formatApiErrorDetail } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { queryKeys } from '@/lib/queryKeys';
import { getSandboxStats, installSandboxPackages, refreshWorkspace } from '../utils/api';

type Target = { id: string; workspaceId: string };

function useStats({ id, workspaceId }: Target) {
  return useQuery({
    queryKey: queryKeys.computers.workspaceStats(id, workspaceId),
    queryFn: () => getSandboxStats(workspaceId),
    staleTime: 30_000,
    retry: false,
  });
}

export function RefreshTools({ id, workspaceId }: Target) {
  const { t } = useTranslation();
  const client = useQueryClient();
  const refresh = useMutation({
    mutationFn: () => refreshWorkspace(workspaceId),
    onSuccess: () => client.invalidateQueries({ queryKey: queryKeys.computers.workspaceStats(id, workspaceId) }),
  });
  return (
    <div className="flex flex-wrap items-center gap-3 py-3 text-sm">
      <Button size="sm" variant="outline" disabled={refresh.isPending} onClick={() => refresh.mutate()}>
        {t('computer.options.refreshTools')}
      </Button>
      {refresh.isSuccess && <span role="status">
        {refresh.data.refreshed_tools
          ? t(refresh.data.skills_uploaded ? 'computer.options.refreshDone' : 'computer.options.toolsOnly')
          : t(refresh.data.skills_uploaded ? 'computer.options.skillsOnly' : 'computer.options.refreshSkipped')}
      </span>}
      {refresh.isError && <span role="alert">{t('computer.options.refreshFailed')}</span>}
    </div>
  );
}

export function WorkspaceStats(target: Target) {
  const { t } = useTranslation();
  const stats = useStats(target);
  const data = stats.data;
  return (
    <section className="computer-upgrade">
      <h3>{t('computer.options.usage')}</h3>
      {stats.isPending && <p role="status">{t('computer.options.loading')}</p>}
      {stats.isError && <p role="alert">{t('computer.options.statsFailed')} <Button size="sm" variant="outline"
        onClick={() => stats.refetch()}>{t('computers:computer.page.retryBrowser')}</Button></p>}
      {data && <dl className="computer-card-spec">
        {data.provider !== 'docker' && data.disk_usage && <div><dt>{t('computer.options.freeSpace')}</dt><dd>{data.disk_usage.available}</dd></div>}
        {data.directory_breakdown.map(entry => <div key={entry.path}>
          <dt className="break-all">{entry.path}</dt><dd>{entry.size}</dd>
        </div>)}
        <div><dt>{t('computers:computer.page.mcp')}</dt><dd>{data.mcp_servers.length}</dd></div>
        <div><dt>{t('computers:computer.page.skills')}</dt><dd>{data.skills.length}</dd></div>
        <div><dt>{t('computer.options.installedHeading')}</dt><dd>{data.packages.length}</dd></div>
      </dl>}
    </section>
  );
}

export function PackageManager({ id, workspaceId }: Target) {
  const { t } = useTranslation();
  const client = useQueryClient();
  const stats = useStats({ id, workspaceId });
  const [input, setInput] = useState('');
  const [filter, setFilter] = useState('');
  // Keep version ranges together, e.g. pandas>=2, <3,numpy.
  const names = input.replace(/,\s*(?=[<>=!~])/g, ',').split(/\s+|,(?![<>=!~])/).filter(Boolean);
  const packages = stats.data?.packages.filter(pkg => pkg.name.toLowerCase().includes(filter.trim().toLowerCase()));
  const install = useMutation({
    mutationFn: () => installSandboxPackages(workspaceId, names),
    onSuccess: result => { if (result.success) setInput(''); },
    onSettled: async () => {
      await Promise.all([
        client.invalidateQueries({ queryKey: queryKeys.computers.workspaceStats(id, workspaceId) }),
        client.resetQueries({ queryKey: queryKeys.computers.runtimeHealth(id) }),
        client.invalidateQueries({ queryKey: queryKeys.computers.runtimeDetails(id) }),
      ]);
    },
  });
  return (
    <section className="computer-upgrade">
      <h3>{t('computer.options.installHeading')}</h3>
      <p className="computer-detail-copy">{t('computer.options.installHelp')}</p>
      <form className="flex flex-wrap items-center gap-2" onSubmit={event => {
        event.preventDefault();
        if (names.length && !install.isPending) install.mutate();
      }}>
        <Input className="min-w-32 flex-1" value={input} disabled={install.isPending}
          placeholder="numpy pandas" aria-label={t('computer.options.installHeading')}
          onChange={event => { install.reset(); setInput(event.target.value); }} />
        <Button type="submit" size="sm" disabled={!names.length || install.isPending}>{t('computer.options.installAction')}</Button>
      </form>
      {install.data?.success && <p role="status">{t('computer.options.installDone')}</p>}
      {(install.isError || install.data?.success === false) && (
        <p className="break-all" role="alert">{install.data?.error || (install.isError && formatApiErrorDetail(install.error, t)) || t('computer.options.installFailed')}</p>
      )}
      {stats.isError && <Button variant="outline" size="sm" onClick={() => stats.refetch()}>
        {t('computer.options.loadFailed')} · {t('computers:computer.page.retryBrowser')}
      </Button>}
      {packages && <details className="text-sm">
        <summary className="cursor-pointer py-2">{t('computer.options.installedHeading')} ({stats.data?.packages.length})</summary>
        <Input value={filter} placeholder={t('computer.options.filterPackages')} aria-label={t('computer.options.filterPackages')}
          onChange={event => setFilter(event.target.value)} />
        <dl className="computer-card-spec">
          {packages.map(pkg => <div key={pkg.name}><dt className="break-all">{pkg.name}</dt><dd>{pkg.version}</dd></div>)}
        </dl>
      </details>}
    </section>
  );
}
