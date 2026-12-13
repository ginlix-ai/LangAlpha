import { useMutation } from '@tanstack/react-query';
import { FolderOpen } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { useAuth } from '@/contexts/AuthContext';
import { useFeatureEnabled } from '@/hooks/useFeatures';
import { changeFinder, useFinderSync } from '@/lib/finder';
import type { Computer } from '@/types/api';

export function FinderRow({ computer }: { computer?: Computer }) {
  const { t } = useTranslation();
  const { userId } = useAuth();
  const allowed = useFeatureEnabled('finder_sync');
  const finder = useFinderSync(true, userId);
  const state = finder.data;
  const change = useMutation({
    mutationFn: async (action: 'enable' | 'open' | 'disable') => {
      if (userId && state && computer) await changeFinder(userId, computer.computer_id, action, state);
    },
    onSettled: () => finder.refetch(),
  });
  if (!state || !computer || state.fingerprint !== computer.ssh?.fingerprint) return null;
  const enabled = state.state !== 'off';
  const revokePending = change.isError && change.variables === 'disable' && !enabled;
  if (!allowed && !enabled && !revokePending) return null;
  const approval = state.state === 'approval';
  return (
    <div className="settings-machine is-static">
      <span className="settings-machine-icon" aria-hidden="true"><FolderOpen /></span>
      <span className="settings-machine-text">
        <span className="settings-machine-label">{t('settings:computers.finder')}</span>
        <span className="settings-machine-desc">
          {approval ? t('settings:computers.finderApproval') : t('settings:computers.finderDescription')}
        </span>
        {enabled && state.failed && (
          <span role="alert" className="settings-machine-desc">{t('settings:computers.finderUnsynced')}</span>
        )}
        {(change.isError || finder.isError) && (
          <span role="alert" className="settings-machine-desc">
            {revokePending
              ? t('settings:computers.finderRevokePending')
              : t('settings:computers.finderError')}
            {finder.isError && (
              <Button
                variant="link"
                className="tap-target ml-1 h-auto p-0 text-xs"
                disabled={finder.isFetching || change.isPending}
                onClick={() => void finder.refetch()}
              >
                {t('common.retry')}
              </Button>
            )}
          </span>
        )}
      </span>
      {enabled && allowed && (
        <Button className="tap-target" size="sm" variant="outline" disabled={change.isPending} onClick={() => change.mutate('open')}>
          {approval ? t('settings:computers.finderSettings') : t('settings:computers.finderOpen')}
        </Button>
      )}
      {(allowed || enabled) && (
        <Button className="tap-target" size="sm" variant="outline" disabled={change.isPending} onClick={() => change.mutate(enabled ? 'disable' : 'enable')}>
          {enabled ? t('settings:computers.finderDisable') : t('settings:computers.finderEnable')}
        </Button>
      )}
    </div>
  );
}
