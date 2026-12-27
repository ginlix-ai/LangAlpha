import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { SwitchRow } from './SwitchRow';

/**
 * Whether the workspace's own bots answer calls from other workspaces' group
 * chats, in the People dialog, set by whoever sets who makes them. Anyone
 * else reads the state.
 */
export function BotOutsideCallsSetting({ on, canManage, disabled, onChange }: {
  on: boolean;
  canManage: boolean;
  disabled?: boolean;
  onChange: (on: boolean) => void;
}) {
  const { t } = useTranslation();
  const id = useId();

  return (
    <SwitchRow
      divided
      id={id}
      label={t('sharedWorkspace.botOutsideCalls.label')}
      description={t('sharedWorkspace.botOutsideCalls.help')}
      checked={on}
      disabled={!canManage || disabled}
      onChange={() => onChange(!on)}
    />
  );
}
