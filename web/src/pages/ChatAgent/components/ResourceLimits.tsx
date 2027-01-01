import { useId, type ReactNode } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';

import { apiErrorReason } from '@/api/errors';
import { Select } from '@/components/ui/select';
import { toast } from '@/components/ui/use-toast';
import { canSetLinuxMemory, getLinuxMemory, setLinuxMemory, type LinuxMemoryError } from '@/lib/desktop';
import { queryKeys } from '@/lib/queryKeys';
import type { Computer, ComputerLimits, ComputersResponse } from '@/types/api';

import { setComputerLimits } from '../utils/api';
import { memoryChoices, coreChoices } from './resourceChoices';

const NONE = '';
const numberOf = (value: string) => (value === NONE ? null : Number(value));

/**
 * The most of a machine of the user's own its agent may use. In the desktop
 * app on the PC itself, also how much of the PC's memory Windows gives Linux,
 * which is what the machine has in the first place.
 */
export function ResourceLimits({ computer, onThisMachine }: { computer: Computer; onThisMachine: boolean }) {
  const { t } = useTranslation();
  const titleId = useId();
  const save = useSaveLimits(computer);
  const limits = computer.ssh?.limits;
  if (!limits) return null;
  const has = computer.ssh?.memory_bytes ? Math.round(computer.ssh.memory_bytes / 2 ** 30) : null;
  const cores = computer.ssh?.cores ?? null;
  const gb = (count: number) => t('computers:computer.machine.gb', { count });
  const upTo = (most: string) => t('computers:computer.limits.upTo', { most });
  const busy = save.isPending || computer.status === 'deleted';
  return (
    <>
      <section className="computer-details-group computer-details-limits" aria-labelledby={titleId}>
        <h3 id={titleId} className="computer-details-title">{t('computers:computer.limits.title')}</h3>
        <dl className="computer-card-spec">
          <Choice label={t('computers:computer.machine.memory')} value={limits.memory_gb} disabled={busy}
            none={has ? t('computers:computer.limits.all', { all: gb(has) }) : t('computers:computer.limits.none')}
            options={memoryChoices(has, limits.memory_gb).map((n) => [n, upTo(gb(n))])}
            onChange={(memory_gb) => save.mutate({ memory_gb })} />
          <Choice label={t('computers:computer.machine.processor')} value={limits.cores} disabled={busy}
            none={cores
              ? t('computers:computer.limits.all', { all: t('computers:computer.page.cores', { count: cores }) })
              : t('computers:computer.limits.none')}
            options={coreChoices(cores, limits.cores).map((n) => [n, upTo(t('computers:computer.page.cores', { count: n }))])}
            onChange={(most) => save.mutate({ cores: most })} />
        </dl>
        <p className="computer-detail-copy">{t('computers:computer.limits.hint')}</p>
      </section>
      {onThisMachine && canSetLinuxMemory() && <LinuxShare />}
    </>
  );
}

function Choice({ label, value, none, options, disabled, onChange }: {
  label: string; value: number | null; none: string; options: [number, string][]; disabled: boolean; onChange: (value: number | null) => void;
}): ReactNode {
  return (
    <div>
      <dt>{label}</dt>
      <dd>
        <Select className="computer-limit-select" aria-label={label} value={value ?? NONE} disabled={disabled} onChange={(e) => onChange(numberOf(e.target.value))}>
          <option value={NONE}>{none}</option>
          {options.map(([n, text]) => <option key={n} value={n}>{text}</option>)}
        </Select>
      </dd>
    </div>
  );
}

const SHARE_ERRORS: Partial<Record<LinuxMemoryError, string>> = {
  busy: 'computers:computer.limits.shareBusy',
  kept: 'computers:computer.limits.shareKept',
};

/** Windows' own setting, for every Linux on the PC. The shell asks before it restarts them. */
function LinuxShare() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const key = queryKeys.desktop.linuxMemory();
  const { data } = useQuery({ queryKey: key, queryFn: getLinuxMemory, staleTime: 0, retry: false, networkMode: 'always' });
  const change = useMutation({
    mutationFn: setLinuxMemory,
    networkMode: 'always',
    onSuccess: (result) => {
      if (result.ok || result.error === 'cancelled') return;
      toast({
        variant: 'destructive',
        title: t('computers:computer.limits.shareFailed'),
        description: SHARE_ERRORS[result.error] && t(SHARE_ERRORS[result.error]!),
      });
    },
    onSettled: () => queryClient.invalidateQueries({ queryKey: key }),
  });
  if (!data) return null;
  const gb = (count: number) => t('computers:computer.machine.gb', { count });
  // Less than is offered where the person's own settings say so: a menu without it would show another.
  const choices = memoryChoices(data.most + 1, data.share).filter((n) => n >= data.least || n === data.share);
  return (
    <section className="computer-details-group computer-details-limits">
      <dl className="computer-card-spec">
        <Choice label={t('computers:computer.limits.share')} value={data.share} disabled={change.isPending}
          none={t('computers:computer.limits.shareWindows')}
          options={choices.map((n) => [n, gb(n)])}
          onChange={(n) => change.mutate(n)} />
      </dl>
      <p className="computer-detail-copy">
        {change.isPending
          ? t('computers:computer.limits.shareChanging')
          : t('computers:computer.limits.shareHint', { total: gb(data.total) })}
      </p>
    </section>
  );
}

/** Saves the limit that changed. The machine takes them before it answers, so the menus show what is in force. */
function useSaveLimits(computer: Computer) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const lists = { queryKey: queryKeys.computers.lists() };
  return useMutation({
    mutationFn: (limits: Partial<ComputerLimits>) => setComputerLimits(computer.computer_id, limits),
    onSuccess: (limits) => {
      queryClient.setQueriesData<ComputersResponse | undefined>(lists, (prev) => prev?.computers && {
        ...prev,
        computers: prev.computers.map((c) =>
          c.computer_id === computer.computer_id && c.ssh ? { ...c, ssh: { ...c.ssh, limits } } : c),
      });
    },
    onError: (err) => toast({
      variant: 'destructive', title: t('computers:computer.limits.failed'), description: apiErrorReason(err, t) ?? undefined,
    }),
    onSettled: () => queryClient.invalidateQueries(lists),
  });
}
