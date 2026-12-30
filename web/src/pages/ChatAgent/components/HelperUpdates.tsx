/**
 * How a Linux machine's helper gets its new versions, in the Connection
 * section: a switch for one the standalone installer put there, which the
 * server updates, and for a packaged one the command, once it is behind. A
 * Mac's helper comes with the app, so nothing shows for it.
 */
import { useId } from 'react';
import { useTranslation } from 'react-i18next';

import type { Computer } from '@/types/api';

import { useMachineChoice } from '../hooks/useMachineChoice';
import { helperUpdatesOf } from '../utils/computerStatus';
import { CopyBox } from './CopyBox';
import { ToggleRow } from './computerParts';
import { updateHelper } from './helperApt';

type Translate = ReturnType<typeof useTranslation>['t'];

function hint(t: Translate, computer: Computer, on: boolean): string {
  const ssh = computer.ssh!;
  const words = { name: computer.name, newer: ssh.helper_newer };
  if (!on) {
    return ssh.helper_newer
      ? t('computers:computer.helperUpdates.offNewer', words)
      : t('computers:computer.helperUpdates.offHint', words);
  }
  if (ssh.helper_update_failed) return t('computers:computer.helperUpdates.failed', words);
  return ssh.helper_newer
    ? t('computers:computer.helperUpdates.onNewer', words)
    : t('computers:computer.helperUpdates.onHint', words);
}

export function HelperUpdates({ computer }: { computer: Computer }) {
  const { t } = useTranslation();
  const mutation = useMachineChoice('helper_auto_update', t('computers:computer.helperUpdates.saveFailed'));
  const hintId = useId();
  const { ssh } = computer;
  const shown = helperUpdatesOf(ssh);
  if (!ssh || !shown) return null;
  if (shown === 'command') {
    return (
      <div className="mt-4 flex flex-col gap-1.5 text-[12px]" style={{ color: 'var(--color-text-secondary)' }} data-testid="helper-updates">
        <p>{t('computers:computer.helperUpdates.packageNewer', { newer: ssh.helper_newer })}</p>
        <CopyBox text={updateHelper} label={t('computers:computer.helperUpdates.command')} />
      </div>
    );
  }
  const on = ssh.helper_auto_update !== false;
  return (
    <div className="mt-4" data-testid="helper-updates">
      <dl className="computer-card-spec mt-0">
        <ToggleRow
          label={t('computers:computer.helperUpdates.label')}
          checked={on}
          onChange={() => mutation.mutate({ computerId: computer.computer_id, on: !on })}
          disabled={mutation.isPending || computer.status === 'deleted'}
          describedBy={hintId}
        />
      </dl>
      <p id={hintId} className="mt-1.5 text-[12px]" style={{ color: 'var(--color-text-secondary)' }}>
        {hint(t, computer, on)}
      </p>
    </div>
  );
}
