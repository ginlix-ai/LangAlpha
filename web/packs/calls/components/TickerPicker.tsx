import { useEffect, useId, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, X } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { isImeComposing } from '@/lib/ime';
import { cn } from '@/lib/utils';
import type { Company } from '../api';
import { useCompanies } from '../hooks';
import { MONO } from './constants';

function useDebounced<T>(value: T, ms: number): T {
  const [settled, setSettled] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setSettled(value), ms);
    return () => clearTimeout(timer);
  }, [value, ms]);
  return settled;
}

const companyLabel = (c: Company) => `${c.symbol} - ${c.name}`;

/**
 * A ticker, searched by symbol or name: a combobox over the pack's company
 * search. `value` null is nothing picked; picking clears the text.
 */
export function TickerPicker({
  id,
  value,
  onChange,
  placeholder,
  keepText = true,
}: {
  id?: string;
  value: Company | null;
  onChange: (company: Company | null) => void;
  placeholder?: string;
  /** Show the pick in the box (a single pick) rather than clearing it (adding to a list). */
  keepText?: boolean;
}) {
  const { t } = useTranslation();
  const own = useId();
  const inputId = id ?? own;
  const listId = `${inputId}-list`;
  const [text, setText] = useState(value && keepText ? companyLabel(value) : '');
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(0);
  const query = useDebounced(text, 250);
  const searching = open && query.trim() !== '' && !(value && keepText && query === companyLabel(value));
  const { data, isFetching, error } = useCompanies(searching ? query : '');
  const results = searching ? (data ?? []) : [];
  const boxRef = useRef<HTMLDivElement>(null);

  // A pick made or cleared from outside shows in the box; adjusted while
  // rendering rather than in an effect, so the box never paints stale text.
  const [shown, setShown] = useState(value);
  if (shown !== value) {
    setShown(value);
    setText(value && keepText ? companyLabel(value) : '');
  }

  useEffect(() => {
    if (!open) return;
    const onDown = (event: PointerEvent) => {
      if (!boxRef.current?.contains(event.target as Node)) setOpen(false);
    };
    document.addEventListener('pointerdown', onDown);
    return () => document.removeEventListener('pointerdown', onDown);
  }, [open]);

  const pick = (company: Company) => {
    onChange(company);
    setOpen(false);
    if (!keepText) setText('');
  };

  return (
    <div ref={boxRef} className="relative">
      <Input
        id={inputId}
        role="combobox"
        aria-expanded={open && results.length > 0}
        aria-controls={listId}
        aria-autocomplete="list"
        aria-activedescendant={open && results[active] ? `${listId}-${active}` : undefined}
        value={text}
        placeholder={placeholder ?? t('calls:summarizer.tickerPlaceholder')}
        autoComplete="off"
        spellCheck={false}
        className="h-10 pr-16"
        onFocus={() => setOpen(true)}
        onChange={(event) => {
          setText(event.target.value);
          setActive(0);
          setOpen(true);
          if (value && keepText) onChange(null);
        }}
        onKeyDown={(event) => {
          if (isImeComposing(event)) return;
          if (event.key === 'ArrowDown') {
            event.preventDefault();
            setOpen(true);
            setActive((i) => Math.min(i + 1, Math.max(results.length - 1, 0)));
          } else if (event.key === 'ArrowUp') {
            event.preventDefault();
            setActive((i) => Math.max(i - 1, 0));
          } else if (event.key === 'Enter' && open && results[active]) {
            event.preventDefault();
            pick(results[active]);
          } else if (event.key === 'Escape') {
            setOpen(false);
          }
        }}
      />
      <div className="absolute right-2 top-1/2 flex -translate-y-1/2 items-center gap-1">
        {value && keepText ? (
          <button
            type="button"
            aria-label={t('calls:common.clear')}
            className="tap-target rounded p-1 hover:bg-(--color-bg-hover)"
            onClick={() => {
              onChange(null);
              setText('');
            }}
          >
            <X aria-hidden="true" className="h-4 w-4" style={{ color: 'var(--color-text-tertiary)' }} />
          </button>
        ) : null}
        <ChevronDown aria-hidden="true" className="h-4 w-4" style={{ color: 'var(--color-text-tertiary)' }} />
      </div>
      {open && searching ? (
        <ul
          id={listId}
          role="listbox"
          className="pop-in absolute z-30 mt-1 max-h-72 w-full overflow-y-auto rounded-lg border bg-popover p-1 shadow-lg"
          style={{ borderColor: 'var(--color-border-muted)' }}
        >
          {results.map((company, index) => (
            <li
              key={`${company.symbol}-${company.exchange ?? ''}`}
              id={`${listId}-${index}`}
              role="option"
              aria-selected={index === active}
              onPointerDown={(event) => event.preventDefault()}
              onClick={() => pick(company)}
              onMouseEnter={() => setActive(index)}
              className={cn('flex cursor-default items-center gap-3 rounded-md px-2.5 py-2 text-sm', index === active && 'bg-(--color-bg-hover)')}
            >
              <span className="w-20 shrink-0 font-medium" style={{ ...MONO, color: 'var(--color-text-primary)' }}>
                {company.symbol}
              </span>
              <span className="min-w-0 flex-1 truncate" style={{ color: 'var(--color-text-secondary)' }}>
                {company.name}
              </span>
              {company.exchange ? (
                <span className="shrink-0 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                  {company.exchange}
                </span>
              ) : null}
            </li>
          ))}
          {results.length === 0 ? (
            <li className="px-2.5 py-3 text-sm" style={{ color: 'var(--color-text-tertiary)' }}>
              {error ? t('calls:summarizer.searchFailed') : isFetching || query !== text ? t('calls:summarizer.searching') : t('calls:summarizer.noMatches')}
            </li>
          ) : null}
        </ul>
      ) : null}
    </div>
  );
}
