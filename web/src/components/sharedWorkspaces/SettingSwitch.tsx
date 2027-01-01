import { useId } from 'react';
import { SwitchRow } from './SwitchRow';

/**
 * One of the workspace's on-off settings in its People dialog. Whoever may
 * manage it turns it; anyone else reads the state.
 */
export function SettingSwitch({ label, description, on, canManage, disabled, onChange }: {
  label: string;
  description: string;
  on: boolean;
  canManage: boolean;
  disabled?: boolean;
  onChange: (on: boolean) => void;
}) {
  const id = useId();
  return (
    <SwitchRow
      divided
      id={id}
      label={label}
      description={description}
      checked={on}
      disabled={!canManage || disabled}
      onChange={() => onChange(!on)}
    />
  );
}
