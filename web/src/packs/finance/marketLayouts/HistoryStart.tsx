import { useSyncExternalStore } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { createDateFormatter } from '@/lib/format';
import type { ValueStore } from '@/lib/valueStore';

const barDate = createDateFormatter({ month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' });

export function HistoryStart({ time, position }: { time: number; position: ValueStore<number | null> }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const x = useSyncExternalStore(position.subscribe, position.get);
  if (x == null) return null;
  const date = barDate(time * 1000, locale);
  const label = t('marketView:chart.historyStarts');

  if (x < 110) {
    return (
      <div className="pointer-events-none absolute top-1 left-2 z-2 flex items-center gap-1.5 rounded-sm bg-(--color-bg-card) px-1 py-0.5 text-[11px] whitespace-nowrap text-(--color-text-secondary)">
        <span className="size-1.5 rounded-full bg-(--color-accent-primary)" />
        {label}
        <span className="font-medium text-(--color-text-primary)">{date}</span>
      </div>
    );
  }

  return (
    <div className="pointer-events-none absolute top-0 bottom-8 z-2 -translate-x-full border-r border-dashed border-(--color-border-strong) pt-4 pr-3 text-right text-xs whitespace-nowrap text-(--color-text-secondary)"
      style={{ left: x }}>
      {label}
      <div className="relative mt-0.5 font-medium text-(--color-text-primary)">
        {date}
        <span className="absolute top-1/2 -right-4 size-1.5 -translate-y-1/2 rounded-full bg-(--color-accent-primary)" />
      </div>
    </div>
  );
}
