import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { SwitchRow } from './SwitchRow';

/**
 * Whether members may bring their own bots into the workspace's chats, in
 * the People dialog. Each member then picks which of their bots go where;
 * managers decide only this. A member reads the state. Off, every bot's
 * seat here stops counting until it is on again.
 */
export function MemberBotsSetting({ on, canManage, disabled, onChange }: {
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
      label={t('sharedWorkspace.memberBots.label')}
      description={t('sharedWorkspace.memberBots.body')}
      checked={on}
      disabled={!canManage || disabled}
      onChange={() => onChange(!on)}
    />
  );
}
