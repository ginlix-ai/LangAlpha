import { useTranslation } from 'react-i18next';
import { motion } from '@/lib/framer';
import { SPRING_INDICATOR } from '@/lib/motion';

const LOOK = {
  on: { x: 18, track: 'var(--color-graphite)', checked: true },
  some: { x: 10, track: 'var(--color-text-quaternary)', checked: 'mixed' },
  off: { x: 2, track: 'var(--color-border-muted)', checked: false },
} as const;

/**
 * One switch over a group, drawn as its rows' own with a middle position for a
 * group that is partly on. A checkbox to a screen reader, since a switch has
 * no in-between. From the middle it switches the rest on.
 */
export function GroupToggle({
  state,
  name,
  disabled,
  onToggle,
}: {
  state: keyof typeof LOOK;
  name: string;
  disabled: boolean;
  onToggle: (enabled: boolean) => void;
}) {
  const { t } = useTranslation();
  const look = LOOK[state];
  return (
    <button
      type="button"
      role="checkbox"
      aria-checked={look.checked}
      aria-label={t('plugins:workspaceSettings.groupToggle', { name })}
      disabled={disabled}
      onClick={() => onToggle(state !== 'on')}
      className="tap-target relative inline-flex h-5 w-9 shrink-0 items-center rounded-full transition-colors"
      style={{ backgroundColor: look.track }}
    >
      <motion.span
        className="inline-block h-4 w-4 rounded-full bg-white"
        style={{ backgroundColor: state === 'off' ? undefined : 'var(--color-bg-page)' }}
        initial={false}
        animate={{ x: look.x }}
        transition={SPRING_INDICATOR}
      />
    </button>
  );
}
