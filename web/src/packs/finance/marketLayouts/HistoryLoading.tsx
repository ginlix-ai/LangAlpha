import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Loader } from '@/components/ui/loader';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { cn } from '@/lib/utils';

/** A fast page only needs the glyph. Keep it in place when the explanation appears. */
export function HistoryLoading({ className }: { className?: string }) {
  const { t } = useTranslation();
  const [slow, setSlow] = useState(false);
  useEffect(() => {
    const timer = setTimeout(() => setSlow(true), 500);
    return () => clearTimeout(timer);
  }, []);

  const label = t('marketView:chart.loadingHistory');
  return (
    <div
      data-html2canvas-ignore="true"
      data-entering={slow || undefined}
      className={cn(
        'pop-in pointer-events-none absolute left-2 z-5 flex max-w-[calc(100%-1.5rem)] origin-left items-center gap-1.5 select-none',
        'rounded-full border border-transparent px-2.5 py-0.5 text-xs font-medium md:left-3 md:py-1',
        className ?? 'top-1 md:top-2',
        slow && 'border-(--color-border-default) bg-(--color-bg-elevated) shadow-(--shadow-card)',
      )}
    >
      <Loader size={16} label={label} className="shrink-0 text-(--color-accent-primary)" />
      {slow && (
        <span aria-hidden="true" className="flex">
          <TextShimmer as="span" duration={1.5} className="[--base-color:var(--color-text-secondary)] [--base-gradient-color:var(--color-text-primary)]">
            {label}
          </TextShimmer>
        </span>
      )}
    </div>
  );
}
