import { useUpgradeComputerRuntime } from '../hooks/useComputerRuntime';
import { useTranslation } from 'react-i18next';
import { apiErrorObject } from '@/api/errors';
import { Button } from '@/components/ui/button';
import type { Computer } from '@/types/api';
import type { ChatMessage } from '@/types/chat';
import { RuntimeProgressNote } from './RuntimeProgressNote';

// A later successful run can mean the agent already worked around the failure.
// Never infer a missing package or a target computer from printed output.
function missingModule(messages: ChatMessage[], id: string): string | undefined {
  for (let i = messages.length - 1; i >= 0; i--) {
    const message = messages[i];
    if (message.role === 'user') break;
    if (message.role !== 'assistant') continue;
    const last = Object.values(message.toolCallProcesses ?? {})
      .filter(call => call.toolName === 'ExecuteCode')
      .sort((a, b) => b.order - a.order)[0];
    if (!last) continue;
    const artifact = last.toolCallResult?.artifact;
    if (!artifact || typeof artifact !== 'object' || !('runtime_upgrade' in artifact)) return;
    const hint = artifact.runtime_upgrade;
    if (!hint || typeof hint !== 'object' || !('computer_id' in hint) || hint.computer_id !== id) return;
    return 'module' in hint && typeof hint.module === 'string' ? hint.module : undefined;
  }
}

export function RuntimeUpgrade({ computer, messages, idle }: {
  computer: Computer; messages: ChatMessage[]; idle: boolean;
}) {
  if (computer.status === 'starting') return <RuntimeProgressNote computerId={computer.computer_id} />;
  if (!idle || computer.ssh?.runtime_profile !== 'minimal') return null;
  const module = missingModule(messages, computer.computer_id);
  return module ? <UpgradeAction computer={computer} module={module} /> : null;
}

export function UpgradeAction({ computer, module }: { computer: Computer; module?: string }) {
  const { t } = useTranslation();
  const upgrade = useUpgradeComputerRuntime(computer.computer_id);
  const phase = computer.ssh?.runtime_upgrade;
  if (phase && phase !== 'failed') return <p role="status" className="text-sm">{t(`computer.options.${phase}`)}</p>;
  if (!['running', 'stopped'].includes(computer.status) && !upgrade.isPending) return null;
  return (
    <div className="flex flex-col items-start gap-2 rounded-xl border p-3 text-sm"
      style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}>
      {module && <p className="font-medium">{t('computers:computer.ssh.upgradeMissing', 'Full includes {{module}}, which is missing on {{computer}}.', {
        module, computer: computer.name,
      })}</p>}
      <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
        {t('computers:computer.ssh.upgradeScope', 'Once Full is ready and work finishes, {{brand}} will restart for all workspaces. Your files stay in place.')}
      </p>
      <Button size="sm" disabled={upgrade.isPending} onClick={() => upgrade.mutate()}>
        {upgrade.isPending && computer.status === 'running'
          ? t('computers:computer.ssh.preparingFull', 'Preparing Full — you can keep working')
          : upgrade.isPending ? t('computers:computer.ssh.upgradePending', 'Requesting upgrade…')
          : t('computers:computer.ssh.upgradeFull', 'Upgrade to Full and restart')}
      </Button>
      {upgrade.isError && <p role="alert" className="text-xs">
        {apiErrorObject(upgrade.error)?.code === 'busy'
          ? t('computers:computer.ssh.upgradeBusy', 'Wait for work on this computer to finish, then try again.')
          : t('computers:computer.ssh.upgradeFailed', 'Couldn’t start the upgrade. Check the computer and try again.')}
      </p>}
    </div>
  );
}
