import { useTranslation } from 'react-i18next';
import type { ShareOut } from '@/types/sharedWorkspaces';
import { SettingChoice } from './SettingChoice';

const OPTIONS: ShareOut[] = ['managers', 'members', 'none'];

/**
 * Who may take a restricted shared workspace's work outside it, in its People
 * dialog. A manager picks one of three; a member reads the choice. The host
 * leaves it out while the workspace is open to everyone, where it does not
 * apply.
 */
export function ShareOutSetting({ value, canManage, disabled, organization, onChange }: {
  value: ShareOut;
  canManage: boolean;
  disabled?: boolean;
  organization: string;
  onChange: (value: ShareOut) => void;
}) {
  const { t } = useTranslation();
  return (
    <SettingChoice
      label={t('sharedWorkspace.shareOut.label')}
      help={t('sharedWorkspace.shareOut.help', { organization })}
      options={OPTIONS}
      nameOf={(v) => t(`sharedWorkspace.shareOut.${v}`)}
      bodyOf={(v) => t(`sharedWorkspace.shareOut.${v}Body`)}
      value={value}
      canManage={canManage}
      disabled={disabled}
      onChange={onChange}
    />
  );
}
