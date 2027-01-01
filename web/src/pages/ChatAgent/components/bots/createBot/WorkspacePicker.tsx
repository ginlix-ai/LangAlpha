/**
 * Where a new bot lives, shown only to someone who may make a bot in a shared
 * workspace: just them (the person's own bot, as always), or one of those
 * workspaces, where it runs for everyone the workspace reaches. Drawn as the
 * presets are, one pressed, so a long list of workspaces wraps.
 */
import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { choiceEdge } from '@/components/ui/choice-edge';
import { cn } from '@/lib/utils';
import type { BotWorkspace } from '@/types/workspaceBots';
import { FIELD_LABEL } from './layout';

export function WorkspacePicker({ choices, value, onChange, disabled }: {
  /** The shared workspaces a bot can be made in; never empty here. */
  choices: readonly BotWorkspace[];
  /** Null: just the person. */
  value: BotWorkspace | null;
  onChange: (next: BotWorkspace | null) => void;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const labelId = useId();
  const options: { key: string; label: string; choice: BotWorkspace | null }[] = [
    { key: 'me', label: t('bots:create.ownerMe'), choice: null },
    ...choices.map((choice) => ({ key: choice.workspace_id, label: choice.name ?? t('bots:shared.thisWorkspace'), choice })),
  ];
  const picked = value?.workspace_id ?? 'me';
  return (
    <div className="mb-2 flex flex-col gap-2">
      <span id={labelId} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
        {t('bots:create.ownerLabel')}
      </span>
      <div role="group" aria-labelledby={labelId} className="flex flex-wrap gap-1.5" data-testid="bot-workspace-picker">
        {options.map(({ key, label, choice }) => {
          const on = picked === key;
          return (
            <button
              key={key}
              type="button"
              aria-pressed={on}
              disabled={disabled}
              onClick={() => onChange(choice)}
              className={cn(
                'press tap-target max-w-full truncate rounded-full border px-3 py-1 text-[0.8125rem] font-medium transition-colors disabled:cursor-not-allowed disabled:opacity-50',
                choiceEdge(on, { disabled }),
              )}
              style={{ color: on ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
            >
              {label}
            </button>
          );
        })}
      </div>
    </div>
  );
}
