import { useEffect, useRef } from 'react';
import { useSearchParams } from 'react-router';
import { useQueryClient } from '@tanstack/react-query';
import { ChevronRight, Plus } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Loader } from '@/components/ui/loader';
import type { Computer } from '@/types/api';
import { computerIdentity, ComputerBadge } from '@/pages/ChatAgent/components/ComputerBadge';
import { RolePills } from '@/pages/ChatAgent/components/computerParts';
import { isWindows } from '@/pages/ChatAgent/components/machineArt/machine';
import { startFailureView } from '@/pages/ChatAgent/components/startFailure';
import { ComputerStatusIndicator } from '@/pages/ChatAgent/components/computerStatusUi';
import { newComputerNote } from '@/pages/ChatAgent/components/providerUi';
import { DiskPercent } from '@/pages/ChatAgent/components/workspaceGallery/DiskPercent';
import { openComputersPanel } from '@/pages/ChatAgent/hooks/computerPanelStore';
import { prefetchComputerProviders, useComputerProviders, useComputers } from '@/pages/ChatAgent/hooks/useComputers';
import { useThisMac, type ThisMac } from '@/pages/ChatAgent/hooks/useRemoteControl';
import { prefetchTierQuota } from '@/pages/ChatAgent/hooks/useTierQuota';
import { liveComputers } from '@/pages/ChatAgent/utils/computerStatus';
import { RestoreMacButton } from '@/pages/ChatAgent/components/MacTroubleNotice';
import { SettingsGroup } from '../components/SettingsLayout';
import { useSettingCopy } from '../components/useSettingCopy';
import { FinderRow } from './FinderRow';
import { ReadinessSetting } from './ReadinessSetting';
import { SETTINGS } from '../sections';

/** Settings owns the list and the address of the selected computer. */
export function ComputersPanel() {
  const { t } = useTranslation();
  const copy = useSettingCopy();
  const queryClient = useQueryClient();
  const { data, isLoading, isError, isFetched, refetch } = useComputers();
  // From the first answer on, a failure included: a retry reads as loading again.
  const listed = isFetched || !isLoading;
  const thisMac = useThisMac({ enabled: true });
  const { data: providerData } = useComputerProviders({ enabled: true });
  const computers = liveComputers(data?.computers);
  const list = copy(SETTINGS.computers);
  const add = copy(SETTINGS.newComputer);
  // The New computer form waits on the providers and the plan's quota.
  const prefetch = () => {
    void prefetchComputerProviders(queryClient);
    void prefetchTierQuota(queryClient);
  };

  // The fix on a Windows PC opens this when the PC needs a new command. It does
  // not know which computer it is here: the one PC that is offline, else the
  // only PC. With more to choose from, the list is where the person picks.
  const [params, setParams] = useSearchParams();
  const wantsCommand = params.get('reconnect') === 'windows' && !!data;
  useEffect(() => {
    if (!wantsCommand) return;
    setParams({ tab: 'computers' }, { replace: true });
    const pcs = computers.filter((computer) => isWindows(computer.ssh));
    const away = pcs.filter((computer) => startFailureView(computer)?.remedy === 'reconnect');
    const [pc, ...more] = away.length ? away : pcs;
    if (pc && !more.length) {
      openComputersPanel({ view: 'details', computerId: pc.computer_id, returnTo: 'settings', reconnect: 'command' });
    }
  }, [wantsCommand, computers, setParams]);

  return (
    // The anchor is the group, as the rows can be none at all: the search
    // then lands on its first control, a machine or New computer.
    <>
      <SettingsGroup id={list.id} title={list.label} description={list.description}>
        {isLoading ? (
          <div className="settings-machine is-static" aria-busy="true">
            <Loader size={14} style={{ color: 'var(--color-accent-primary)' }} />
            <span className="settings-machine-desc">{t('computers:computer.loading', 'Loading computers')}</span>
          </div>
        ) : isError && !data ? (
          <div className="settings-machine is-static">
            <span className="settings-machine-desc flex-1" role="alert">{t('settings:computers.loadFailed')}</span>
            <Button variant="outline" size="sm" onClick={() => void refetch()}>{t('common.retry')}</Button>
          </div>
        ) : (
          computers.map((computer) => (
            <MachineRow
              key={computer.computer_id}
              computer={computer}
              thisMac={thisMac.of(computer)}
            />
          ))
        )}
        {/* With the list, so neither row is pressed out from under the pointer
            by the machines landing above it. */}
        {listed && thisMac.status?.supported && thisMac.status.service === 'on' && (
          <FinderRow computer={computers.find((computer) => thisMac.of(computer))} />
        )}
        {listed && <button
          type="button"
          id={add.id}
          className="settings-machine"
          onClick={() => openComputersPanel({ view: 'create', returnTo: 'settings' })}
          onPointerEnter={prefetch}
          onFocus={prefetch}
          data-testid="settings-new-computer"
        >
          <span className="settings-machine-icon is-add" aria-hidden="true"><Plus /></span>
          <span className="settings-machine-text">
            <span className="settings-machine-label">{add.label}</span>
            <span className="settings-machine-desc">{newComputerNote(t, providerData?.providers)}</span>
          </span>
        </button>}
      </SettingsGroup>
      {listed && providerData?.idle_stop && <ReadinessSetting profiles={providerData.idle_stop} />}
    </>
  );
}

/**
 * One machine: its kind's glyph, its name and pills, and what it is doing.
 * The whole row opens it, by a button stretched over it, so the one thing
 * that puts this Mac right can sit on the row as a button of its own.
 */
function MachineRow({ computer, thisMac }: { computer: Computer; thisMac: ThisMac | null }) {
  const { t } = useTranslation();
  const [, setParams] = useSearchParams();
  const isThisMac = thisMac !== null;
  const Icon = computerIdentity(t, computer, isThisMac).icon;
  const workspaces = computer.workspace_count;
  const openRef = useRef<HTMLButtonElement>(null);
  return (
    <div className="settings-machine is-split">
      <button
        ref={openRef}
        type="button"
        className="settings-machine-open"
        onClick={() => setParams({ tab: 'computers', computer: computer.computer_id })}
        data-testid="settings-computer"
        data-computer-id={computer.computer_id}
      >
        <span className="settings-machine-icon" aria-hidden="true"><Icon /></span>
        <span className="settings-machine-text">
          <span className="settings-machine-name">
            <span className="settings-machine-label truncate">{computer.name}</span>
            <RolePills computer={computer} />
          </span>
          <span className="settings-machine-desc settings-machine-facts">
            <ComputerStatusIndicator computer={computer} glyphSize={10} />
            <ComputerBadge computer={computer} isThisMac={isThisMac} name={computer.name} variant="plain" />
            {/* The dot goes with its fact, so a wrap never leaves one at a line's end. */}
            {typeof workspaces === 'number' && (
              <span className="inline-flex gap-1.5 whitespace-nowrap">
                <span aria-hidden="true">·</span>
                {t('computer.workspaceCount', '{{count}} workspaces', { count: workspaces })}
              </span>
            )}
          </span>
        </span>
        <DiskPercent computer={computer} className="text-xs" />
      </button>
      {thisMac?.trouble && <RestoreMacButton trouble={thisMac.trouble} onPress={() => openRef.current?.focus()} />}
      <ChevronRight className="settings-row-chevron" aria-hidden="true" />
    </div>
  );
}
