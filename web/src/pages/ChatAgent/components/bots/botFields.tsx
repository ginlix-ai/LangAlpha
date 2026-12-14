/**
 * What the New bot dialog and a bot's settings page both draw: the handle
 * field and its note. The choices for how a bot works and replies are
 * botStyles.
 */
import type { KeyboardEvent, Ref } from 'react';
import { useTranslation } from 'react-i18next';
import { Input } from '@/components/ui/input';
import { BOT_HANDLE_MAX, isValidBotHandle, typedHandle } from '@/lib/bots';

/** Whether a handle is shown as wrong: the server refused it, or it breaks
 *  the server's rule. */
function handleInvalid(handle: string, error: string | null): boolean {
  return !!error || (!!handle && !isValidBotHandle(handle));
}

/** A handle field: the `@` drawn before it, the value in mono. It hands
 *  `onChange` the handle as typed (`typedHandle`). */
export function HandleInput({ id, inputRef, value, error, describedBy, onChange, onBlur, onKeyDown, disabled }: {
  id: string;
  inputRef?: Ref<HTMLInputElement>;
  value: string;
  /** Why the server refused the handle. */
  error: string | null;
  describedBy?: string;
  onChange: (handle: string) => void;
  onBlur?: () => void;
  onKeyDown?: (event: KeyboardEvent<HTMLInputElement>) => void;
  disabled?: boolean;
}) {
  const invalid = handleInvalid(value, error);
  return (
    <div className="relative">
      <span
        aria-hidden="true"
        className="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 font-mono text-sm"
        style={{ color: 'var(--color-text-tertiary)' }}
      >
        @
      </span>
      <Input
        id={id}
        ref={inputRef}
        value={value}
        maxLength={BOT_HANDLE_MAX}
        aria-invalid={invalid || undefined}
        aria-describedby={describedBy}
        spellCheck={false}
        autoCapitalize="none"
        autoComplete="off"
        disabled={disabled}
        onChange={(e) => onChange(typedHandle(e.target.value))}
        onBlur={onBlur}
        onKeyDown={onKeyDown}
        className="pl-7 font-mono"
        style={invalid ? { borderColor: 'var(--color-loss)' } : undefined}
      />
    </div>
  );
}

/** What the handle field needs, or why the server refused it. */
export function HandleNote({ id, handle, error }: { id: string; handle: string; error: string | null }) {
  const { t } = useTranslation();
  const invalid = handleInvalid(handle, error);
  const text = error ?? (invalid || !handle ? t('bots:fields.handleRule') : null);
  if (!text) return <span id={id} hidden />;
  return (
    <p
      id={id}
      role={error ? 'alert' : undefined}
      className="-mt-2 text-xs"
      style={{ color: invalid ? 'var(--color-loss)' : 'var(--color-text-tertiary)' }}
    >
      {text}
    </p>
  );
}
