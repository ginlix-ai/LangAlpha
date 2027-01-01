import { useTranslation } from 'react-i18next';
import type { BotMakers } from '@/types/sharedWorkspaces';
import { SettingChoice } from './SettingChoice';

const OPTIONS: BotMakers[] = ['members', 'managers'];

/**
 * Who may make a bot in a shared workspace, in its People dialog. A manager
 * or an organization admin picks one of two; anyone else reads the
 * choice. Bots already made stay either way.
 */
export function BotMakersSetting({ value, canManage, disabled, onChange }: {
  value: BotMakers;
  canManage: boolean;
  disabled?: boolean;
  onChange: (value: BotMakers) => void;
}) {
  const { t } = useTranslation();
  return (
    <SettingChoice
      label={t('sharedWorkspace.botMakers.label')}
      help={t('sharedWorkspace.botMakers.help')}
      options={OPTIONS}
      nameOf={(v) => t(`sharedWorkspace.botMakers.${v}`)}
      bodyOf={(v) => t(`sharedWorkspace.botMakers.${v}Body`)}
      value={value}
      canManage={canManage}
      disabled={disabled}
      onChange={onChange}
    />
  );
}
