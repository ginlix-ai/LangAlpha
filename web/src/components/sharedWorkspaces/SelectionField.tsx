import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Plus, X } from 'lucide-react';

/** Keep the picker in the same row as the choices it adds. */
export function AddChoice({ label, disabled, onPick, children }: {
  label: string;
  disabled: boolean;
  onPick: (value: string) => void;
  children: ReactNode;
}) {
  return (
    <label className="rings-within owns-its-edge relative inline-flex h-7 shrink-0 items-center gap-1 rounded-md px-1.5 text-sm text-(--color-text-secondary) hover:bg-(--color-bg-hover)">
      <Plus aria-hidden size={15} />
      <span aria-hidden>{label}</span>
      <select
        aria-label={label}
        value=""
        disabled={disabled}
        onChange={(e) => onPick(e.target.value)}
        className="absolute inset-x-0 top-1/2 h-full w-full -translate-y-1/2 cursor-pointer opacity-0 disabled:cursor-default pointer-coarse:h-11"
      >
        <option value="" disabled>{label}</option>
        {children}
      </select>
    </label>
  );
}

export function SelectionField({ children }: { children: ReactNode }) {
  return (
    <div
      data-slot="input"
      className="rings-within owns-its-edge flex min-h-9 min-w-0 flex-wrap items-center gap-1.5 rounded-md border border-input bg-background px-1.5 py-[3px]"
    >
      {children}
    </div>
  );
}

export function SelectionChip({ name, onRemove, disabled }: {
  name: string;
  onRemove: () => void;
  disabled: boolean;
}) {
  const { t } = useTranslation();
  return (
    <button
      type="button"
      className="tap-target inline-flex h-7 max-w-full items-center gap-1 rounded-md bg-(--color-bg-hover) px-2 text-sm [--tap-target-w:100%]"
      aria-label={t('sharedWorkspace.removeSelection', { name })}
      onClick={onRemove}
      disabled={disabled}
    >
      <span className="truncate">{name}</span>
      <X aria-hidden size={14} />
    </button>
  );
}
