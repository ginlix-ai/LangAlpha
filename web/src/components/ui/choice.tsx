/**
 * A radio option and a checkbox in the app's own drawn marks.
 *
 * The native input stays, unseen over the row it covers, so it keeps the
 * keyboard (arrow keys within a radio group, Space on a checkbox) and takes its
 * accessible name from the label around it. It is the row's size because what
 * clicks a control by its own box, assistive software and test tools among
 * them, would otherwise aim at a clipped pixel beside the mark. `rings-within`
 * rings the row on its behalf, which only works while the input is the label's
 * direct child. The row's
 * layout and surface are the caller's; the cursor and the disabled fade are
 * decided here, so every unavailable choice reads the same.
 */
import type { CSSProperties, ReactNode } from 'react';
import { Check } from 'lucide-react';
import { cn } from '@/lib/utils';

interface ChoiceProps {
  checked: boolean;
  disabled?: boolean;
  /** For a host that swaps the question in for the control that raised it,
   *  so keyboard focus is not left on the page body. */
  autoFocus?: boolean;
  /** The row's layout and surface: alignment, gap, padding, radius, fill. */
  className?: string;
  style?: CSSProperties;
  /** Where the mark sits, e.g. `mt-0.5` to meet the first line of a
   *  top-aligned row. */
  markClassName?: string;
  /** For a row whose text holds more than its name, such as a description. */
  'aria-labelledby'?: string;
  'aria-describedby'?: string;
  /** The row's tooltip, for a name that may be cut short. */
  title?: string;
  children: ReactNode;
}

// `relative` keeps the input inside its row. Placed against a farther box,
// focusing it scrolls that box: inside a dialog, the whole panel.
// The pointer passes through it to the row, which is its label.
const INPUT = 'pointer-events-none absolute inset-0 m-0 h-full w-full opacity-0';

function rowClassName(disabled: boolean | undefined, className: string | undefined): string {
  return cn('rings-within relative flex', disabled ? 'cursor-not-allowed opacity-50' : 'cursor-pointer', className);
}

/** The ring grows with the text beside it, as the checkbox's box does. */
const RADIO_SIZE = {
  sm: { ring: 'h-3.5 w-3.5', dot: 'h-1.5 w-1.5' },
  md: { ring: 'h-4 w-4', dot: 'h-2 w-2' },
} as const;

export function RadioChoice<V extends string>({
  name,
  value,
  onSelect,
  onReselect,
  size = 'sm',
  checked,
  disabled,
  autoFocus,
  className,
  style,
  markClassName,
  'aria-labelledby': labelledBy,
  'aria-describedby': describedBy,
  title,
  children,
}: ChoiceProps & {
  name: string;
  value: V;
  onSelect: (value: V) => void;
  /** Picking the choice already checked, by click, Space or Enter, which a radio's change never reports. */
  onReselect?: (value: V) => void;
  size?: keyof typeof RADIO_SIZE;
}) {
  const dims = RADIO_SIZE[size];
  return (
    <label className={rowClassName(disabled, className)} style={style} title={title}>
      <input
        type="radio"
        name={name}
        value={value}
        checked={checked}
        disabled={disabled}
        autoFocus={autoFocus}
        aria-labelledby={labelledBy}
        aria-describedby={describedBy}
        onChange={() => onSelect(value)}
        onClick={() => { if (checked) onReselect?.(value); }}
        onKeyDown={(e) => {
          if (e.key === 'Enter' && checked && onReselect) {
            e.preventDefault();
            onReselect(value);
          }
        }}
        className={INPUT}
      />
      <span
        aria-hidden="true"
        data-slot="radio"
        className={cn('flex shrink-0 items-center justify-center rounded-full border', dims.ring, markClassName)}
        style={{ borderColor: checked ? 'var(--color-btn-primary-bg)' : 'var(--color-text-quaternary)' }}
      >
        {checked && <span className={cn('rounded-full', dims.dot)} style={{ backgroundColor: 'var(--color-btn-primary-bg)' }} />}
      </span>
      {children}
    </label>
  );
}

/** The box grows with the text beside it: `sm` sits with `text-xs`, `md`
 *  with `text-sm`. */
const CHECKBOX_SIZE = {
  sm: { box: 'h-3.5 w-3.5', check: 'h-2.5 w-2.5' },
  md: { box: 'h-4 w-4', check: 'h-3 w-3' },
} as const;

export function CheckboxChoice({
  onCheckedChange,
  size = 'sm',
  checked,
  disabled,
  autoFocus,
  className,
  style,
  markClassName,
  'aria-labelledby': labelledBy,
  'aria-describedby': describedBy,
  title,
  children,
}: ChoiceProps & {
  onCheckedChange: (checked: boolean) => void;
  size?: keyof typeof CHECKBOX_SIZE;
}) {
  const dims = CHECKBOX_SIZE[size];
  return (
    <label className={rowClassName(disabled, className)} style={style} title={title}>
      <input
        type="checkbox"
        checked={checked}
        disabled={disabled}
        autoFocus={autoFocus}
        aria-labelledby={labelledBy}
        aria-describedby={describedBy}
        onChange={(e) => onCheckedChange(e.target.checked)}
        className={INPUT}
      />
      <span
        aria-hidden="true"
        data-slot="checkbox"
        className={cn('flex shrink-0 items-center justify-center rounded-[3px] border', dims.box, markClassName)}
        style={checked
          ? { backgroundColor: 'var(--color-btn-primary-bg)', borderColor: 'var(--color-btn-primary-bg)' }
          : { borderColor: 'var(--color-text-quaternary)' }}
      >
        {checked && <Check className={dims.check} strokeWidth={3} style={{ color: 'var(--color-btn-primary-text)' }} />}
      </span>
      {children}
    </label>
  );
}
