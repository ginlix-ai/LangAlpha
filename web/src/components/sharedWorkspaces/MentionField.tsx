import { useId, useRef, useState, type ClipboardEventHandler, type ReactNode } from 'react';
import { Popover, PopoverAnchor, PopoverContent } from '@/components/ui/popover';
import { isImeComposing } from '@/lib/ime';
import { cn } from '@/lib/utils';
import { SelectionField } from './SelectionField';

export function MentionField({
  id, label, placeholder, busy, open, setOpen, value, onChange, options, empty, onPick,
  onPaste, onEnter, preferTyped, optionClassName, children,
}: {
  id: string;
  label: string;
  placeholder: string;
  busy: boolean;
  open: boolean;
  setOpen: (open: boolean) => void;
  value: string;
  onChange: (text: string) => void;
  options: { id: string; content: ReactNode }[];
  empty?: string;
  onPick: (id: string) => void;
  onPaste?: ClipboardEventHandler<HTMLInputElement>;
  onEnter?: () => void;
  preferTyped?: boolean;
  /** Added to each option's row, as a phone's taller rows. */
  optionClassName?: string;
  children?: ReactNode;
}) {
  const listId = useId();
  const list = useRef<HTMLDivElement>(null);
  const [index, setIndex] = useState<number | null>(null);
  const active = index !== null && options[index] ? index : 0;
  const showResults = open && !busy && (!!options.length || !!empty);
  const show = () => {
    if (list.current) list.current.scrollTop = 0;
    setIndex(null);
    setOpen(true);
  };
  const pick = (key: string) => {
    setOpen(false);
    onPick(key);
  };

  return (
    <Popover open={showResults} onOpenChange={setOpen}>
      <PopoverAnchor asChild>
        <div className="min-w-0 flex-1">
          <SelectionField>
            {children}
            <input
              className="h-7 min-w-0 flex-[1_1_6rem] bg-transparent px-1.5 text-base placeholder:text-muted-foreground sm:text-sm"
              id={id}
              role="combobox"
              aria-autocomplete="list"
              aria-expanded={showResults}
              aria-controls={showResults ? listId : undefined}
              aria-activedescendant={showResults && options.length ? `${listId}-${active}` : undefined}
              placeholder={placeholder}
              autoComplete="off"
              disabled={busy}
              value={value}
              onChange={(e) => {
                show();
                onChange(e.target.value);
              }}
              onPaste={onPaste}
              onBlur={() => setOpen(false)}
              onFocus={show}
              onClick={show}
              onKeyDown={(e) => {
                if (isImeComposing(e)) return;
                if (e.key === 'Escape' && (showResults || (open && value))) {
                  e.preventDefault();
                  e.stopPropagation();
                  setOpen(false);
                } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                  if (!open) {
                    e.preventDefault();
                    show();
                  } else if (options.length) {
                    e.preventDefault();
                    const next = (active + (e.key === 'ArrowDown' ? 1 : -1) + options.length) % options.length;
                    setIndex(next);
                    document.getElementById(`${listId}-${next}`)?.scrollIntoView?.({ block: 'nearest' });
                  }
                } else if (e.key === 'Enter') {
                  if (showResults && options.length && (!preferTyped || index !== null)) {
                    e.preventDefault();
                    pick(options[active].id);
                  } else if (onEnter) {
                    e.preventDefault();
                    onEnter();
                  }
                }
              }}
            />
          </SelectionField>
        </div>
      </PopoverAnchor>
      <PopoverContent
        ref={list}
        id={listId}
        role="listbox"
        aria-label={label}
        align="start"
        collisionPadding={12}
        hideWhenDetached
        onOpenAutoFocus={(e) => e.preventDefault()}
        onCloseAutoFocus={(e) => e.preventDefault()}
        onInteractOutside={(e) => { if (e.target === document.getElementById(id)) e.preventDefault(); }}
        className="w-(--radix-popover-trigger-width) max-h-[min(12rem,var(--radix-popover-content-available-height))] overflow-y-auto overscroll-contain p-1"
      >
        {options.map((option, i) => (
          <div
            key={option.id}
            id={`${listId}-${i}`}
            role="option"
            aria-selected={i === active}
            className={cn('flex cursor-pointer items-center gap-2 rounded px-2 py-1.5 text-sm aria-selected:bg-(--color-bg-hover)', optionClassName)}
            onMouseDown={(e) => e.preventDefault()}
            onMouseMove={() => setIndex(i)}
            onClick={() => pick(option.id)}
          >
            {option.content}
          </div>
        ))}
        {!options.length && empty && (
          <p role="status" className="px-2 py-1.5 text-xs text-(--color-text-tertiary)">{empty}</p>
        )}
      </PopoverContent>
    </Popover>
  );
}
