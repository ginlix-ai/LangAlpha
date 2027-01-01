import { useId } from 'react';
import { RadioChoice } from '@/components/ui/choice';
import { cn } from '@/lib/utils';

/**
 * One of the workspace's settings with a few named values, in its People
 * dialog. Whoever may manage it picks one; anyone else reads the choice as text.
 */
export function SettingChoice<V extends string>({ label, help, options, nameOf, bodyOf, value, canManage, disabled, onChange }: {
  label: string;
  help: string;
  options: readonly V[];
  nameOf: (value: V) => string;
  bodyOf: (value: V) => string;
  value: V;
  canManage: boolean;
  disabled?: boolean;
  onChange: (value: V) => void;
}) {
  const name = useId();
  const labelId = useId();
  const helpId = useId();

  return (
    <div className="flex min-w-0 flex-col gap-2 border-t pt-4" style={{ borderColor: 'var(--color-border-muted)' }}>
      <div className="flex min-w-0 flex-col gap-0.5 text-sm">
        <span id={labelId} className="font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {label}
        </span>
        <span id={helpId} style={{ color: 'var(--color-text-secondary)' }}>
          {help}
        </span>
      </div>
      {canManage ? (
        <div role="radiogroup" aria-labelledby={labelId} aria-describedby={helpId} className="flex flex-col gap-0.5">
          {options.map((v) => {
            const checked = v === value;
            return (
              <RadioChoice
                key={v}
                name={name}
                value={v}
                checked={checked}
                disabled={disabled}
                onSelect={onChange}
                aria-labelledby={`${name}-${v}-label`}
                aria-describedby={`${name}-${v}-body`}
                markClassName="mt-[3px]"
                className={cn(
                  'items-start gap-2.5 rounded-md px-2 py-1.5 transition-colors',
                  checked ? 'bg-(--color-bg-hover)' : 'hover:bg-(--color-bg-subtle)',
                )}
              >
                <span className="flex min-w-0 flex-col">
                  <span id={`${name}-${v}-label`} className="text-sm" style={{ color: 'var(--color-text-primary)' }}>{nameOf(v)}</span>
                  <span id={`${name}-${v}-body`} className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{bodyOf(v)}</span>
                </span>
              </RadioChoice>
            );
          })}
        </div>
      ) : (
        <div className="flex min-w-0 flex-col rounded-md px-2 py-1.5" style={{ backgroundColor: 'var(--color-bg-hover)' }}>
          <span className="text-sm" style={{ color: 'var(--color-text-primary)' }}>{nameOf(value)}</span>
          <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{bodyOf(value)}</span>
        </div>
      )}
    </div>
  );
}
