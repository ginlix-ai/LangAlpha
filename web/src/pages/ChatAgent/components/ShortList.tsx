import type { ReactElement } from 'react';
import { useTranslation } from 'react-i18next';

import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';

/** A few rows whole, and the others a press away, so the dialog never scrolls for them. */
export function ShortList({ label, rows, total = rows.length, shows = 5 }: {
  label: string;
  rows: ReactElement[];
  /** How many there are, where `rows` holds only the first. */
  total?: number;
  /** Rows it takes where it stands, the one that opens the rest included. */
  shows?: number;
}) {
  const { t } = useTranslation();
  const shown = rows.length > shows ? shows - 1 : rows.length;
  const more = total - shown;
  const beyond = total - rows.length;
  return (
    <ul aria-label={label} className="flex flex-col gap-1.5 rounded-md border px-3 py-2 text-xs"
      style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}>
      {rows.slice(0, shown).map((row) => <li key={row.key}>{row}</li>)}
      {more > 0 && (
        <li className="flex">
          <Popover>
            <PopoverTrigger asChild>
              <button type="button" className="tap-target tabular-nums underline underline-offset-2 text-(--color-text-secondary) hover:text-(--color-text-primary)">
                {t('computers:homePlacement.andMore', { count: more })}
              </button>
            </PopoverTrigger>
            <PopoverContent align="start" className="max-h-[min(280px,var(--radix-popover-content-available-height))] w-[min(440px,calc(100vw-32px))] overflow-y-auto p-3">
              <ul aria-label={label} className="flex flex-col gap-1.5 text-xs">
                {rows.slice(shown).map((row) => <li key={row.key}>{row}</li>)}
                {beyond > 0 && <li className="tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>+{beyond}</li>}
              </ul>
            </PopoverContent>
          </Popover>
        </li>
      )}
    </ul>
  );
}
