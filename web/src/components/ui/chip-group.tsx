/**
 * Pick from a short list, drawn as pills: any number of them, or one.
 *
 * Any number (the default): a pill takes a check when picked, and is as wide
 * picked as not: the check grows in inside the pill's own padding and the
 * label slides over to make room, so a pick never rewraps the row and sends
 * the chips after it onto another line. Native checkboxes underneath, as
 * `CheckboxChoice` does: Space toggles the focused chip and each takes its
 * name from its own label. A row of checkboxes gives Tab one stop per chip;
 * the arrow keys walk the row as well, since a wrapped row of pills reads as
 * one control. Enter is left alone, so a page can take it to mean "continue".
 *
 * One (`mode="single"`): native radios, so Tab stops once and the arrow keys
 * walk the row and pick as they go; the picked pill shows by its edge and
 * fill alone. A chip may draw its `content` (a swatch, a drawing) in place
 * of its label, which then names it to a screen reader and as a tooltip.
 */
import type { KeyboardEvent, ReactNode } from 'react';
import { Check } from 'lucide-react';
import { cn } from '@/lib/utils';

export interface ChipOption<V extends string> {
  value: V;
  label: ReactNode;
  /** Drawn in the chip in place of `label` (single mode). */
  content?: ReactNode;
}

interface CommonProps<V extends string> {
  options: ReadonlyArray<ChipOption<V>>;
  /** id of the visible question naming the group. */
  labelledBy: string;
}

interface MultipleProps<V extends string> extends CommonProps<V> {
  mode?: 'multiple';
  /** Picked values, in the order they were picked. */
  values: readonly V[];
  id?: string;
  /** id of what is wrong with the picks, read out with the group. */
  describedBy?: string;
  /** A pick appends, so the order of `values` stays the order of picking. */
  onChange: (values: V[]) => void;
}

interface SingleProps<V extends string> extends CommonProps<V> {
  mode: 'single';
  /** The radios' group name, unique on the page. */
  name: string;
  value: V;
  onChange: (value: V) => void;
  /** `sm` for a row of states under a preview; `md` (the default) beside a form. */
  size?: 'sm' | 'md';
}

export type ChipGroupProps<V extends string> = MultipleProps<V> | SingleProps<V>;

/** The pill, picked or not. */
const PILL = 'rings-within press relative inline-flex cursor-pointer items-center rounded-full border text-sm';
const pillState = (checked: boolean) =>
  checked
    ? 'border-(--color-text-primary) bg-(--color-bg-tag) text-(--color-text-primary)'
    : 'border-(--color-border-muted) bg-(--color-bg-card) text-(--color-text-secondary) hover:border-(--color-border-default) hover:text-(--color-text-primary)';

const STEP: Record<string, number> = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 };

function moveFocus(event: KeyboardEvent<HTMLDivElement>) {
  const step = STEP[event.key];
  if (!step) return;
  const inputs = [...event.currentTarget.querySelectorAll<HTMLInputElement>('input[type="checkbox"]:not(:disabled)')];
  const at = inputs.indexOf(event.target as HTMLInputElement);
  if (at === -1) return;
  event.preventDefault();
  inputs[(at + step + inputs.length) % inputs.length]?.focus();
}

export function ChipGroup<V extends string>(props: ChipGroupProps<V>) {
  if (props.mode === 'single') return <ChipRadios {...props} />;
  const { values, onChange, options, labelledBy, id, describedBy } = props;
  return (
    <div role="group" id={id} data-slot="chip-group" aria-labelledby={labelledBy} aria-describedby={describedBy} onKeyDown={moveFocus} className="flex flex-wrap gap-2">
      {options.map((option) => {
        const checked = values.includes(option.value);
        return (
          <label
            key={option.value}
            data-state={checked ? 'checked' : 'unchecked'}
            className={cn(PILL, 'h-9 px-[19px]', pillState(checked))}
          >
            <input
              type="checkbox"
              checked={checked}
              onChange={(e) =>
                onChange(
                  e.target.checked
                    ? [...values, option.value]
                    : values.filter((v) => v !== option.value),
                )
              }
              className="sr-only"
            />
            {/* 19px either side of the label; picked, the check takes 8 to
                22 and the label moves 7 over, leaving a 4px gap and 12 on
                the right. Transforms, so the pill itself never changes. */}
            <Check
              aria-hidden="true"
              className={cn(
                'absolute left-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 transition-[opacity,scale]',
                checked ? 'scale-100 opacity-100' : 'opacity-0 motion-safe:scale-50',
              )}
              strokeWidth={2.5}
              style={{ color: 'var(--color-text-primary)' }}
            />
            <span
              className={cn(
                'whitespace-nowrap transition-[translate] motion-reduce:transition-none',
                checked ? 'translate-x-[7px]' : 'translate-x-0',
              )}
            >
              {option.label}
            </span>
          </label>
        );
      })}
    </div>
  );
}

function ChipRadios<V extends string>({ name, value, onChange, options, labelledBy, size = 'md' }: SingleProps<V>) {
  return (
    <div role="radiogroup" data-slot="chip-group" aria-labelledby={labelledBy} className="flex flex-wrap gap-1.5">
      {options.map((option) => {
        const checked = option.value === value;
        const drawn = option.content !== undefined;
        return (
          <label
            key={option.value}
            data-state={checked ? 'checked' : 'unchecked'}
            title={drawn && typeof option.label === 'string' ? option.label : undefined}
            className={cn(
              PILL,
              'tap-target justify-center',
              size === 'sm' ? 'h-8 min-w-8 text-[0.8125rem]' : 'h-10 min-w-10',
              drawn ? 'px-1' : size === 'sm' ? 'px-3' : 'px-3.5',
              pillState(checked),
            )}
          >
            <input type="radio" name={name} value={option.value} checked={checked} onChange={() => onChange(option.value)} className="sr-only" />
            {drawn ? (
              <>
                <span className="sr-only">{option.label}</span>
                <span aria-hidden="true" className="inline-grid place-items-center">{option.content}</span>
              </>
            ) : option.label}
          </label>
        );
      })}
    </div>
  );
}
