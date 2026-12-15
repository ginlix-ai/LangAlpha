import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowRight } from 'lucide-react';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { Loader } from '@/components/ui/loader';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { useNow } from '@/hooks/useNow';
import type { PlanStatus } from './api';
import { useAskInChat } from './components/askInChat';
import { PlanCard } from './components/PlanCard';
import { useDeskPlans } from './hooks';

const STARTERS = ['gold', 'stock', 'fx'] as const;

/** The reader's calendar day, `YYYY-MM-DD`, for "has this plan run out". */
function localDay(now: number): string {
  const d = new Date(now);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

/**
 * The Desk: every trade plan the agent recorded, against the live price,
 * newest first. A newer plan on an instrument replaces the older one, so the
 * open tab is the book as it stands.
 */
export default function DeskPage() {
  const { t } = useTranslation();
  const [tab, setTab] = useState<Extract<PlanStatus, 'open' | 'closed'>>('open');
  const plans = useDeskPlans(tab);
  const today = localDay(useNow(60_000));
  const ask = useAskInChat();

  return (
    <div className="flex h-full flex-col overflow-y-auto">
      <div
        className="flex min-h-14 flex-wrap items-center gap-x-4 gap-y-2 border-b px-4 py-2 sm:px-6"
        style={{ borderColor: 'var(--color-border-muted)' }}
      >
        <div className="flex items-center gap-3">
          <SidebarReveal />
          <h1 className="title-font text-base font-semibold" style={{ color: 'var(--color-text-primary)' }}>
            {t('desk:title')}
          </h1>
        </div>
        <span aria-hidden="true" className="hidden h-5 w-px sm:block" style={{ background: 'var(--color-border-muted)' }} />
        <div role="tablist" aria-label={t('desk:tabs.label')} className="flex items-stretch gap-4 self-stretch">
          {(['open', 'closed'] as const).map((value) => {
            const selected = tab === value;
            return (
              <button
                key={value}
                type="button"
                role="tab"
                aria-selected={selected}
                onClick={() => setTab(value)}
                className="tap-target relative text-sm transition-colors"
                style={{ color: selected ? 'var(--color-text-primary)' : 'var(--color-text-tertiary)' }}
              >
                {t(`desk:tabs.${value}`)}
                {selected ? (
                  <span
                    aria-hidden="true"
                    className="absolute inset-x-0 -bottom-2 h-0.5 rounded-full"
                    style={{ background: 'var(--color-accent-primary)' }}
                  />
                ) : null}
              </button>
            );
          })}
        </div>
      </div>

      <main className="mx-auto flex w-full max-w-[1080px] flex-col gap-5 px-4 py-6 sm:px-6 sm:py-8">
        <p className="text-sm leading-6" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('desk:lead')}
        </p>

        {plans.isPending ? (
          <div role="status" className="flex items-center gap-2 text-sm">
            <Loader size={14} label={t('desk:loading')} />
            <TextShimmer as="span">{t('desk:loading')}</TextShimmer>
          </div>
        ) : plans.isError ? (
          <p role="alert" className="text-sm" style={{ color: 'var(--color-loss)' }}>
            {t('desk:errors.load')}
          </p>
        ) : plans.data.length ? (
          plans.data.map((plan) => <PlanCard key={plan.plan_id} plan={plan} today={today} />)
        ) : tab === 'open' ? (
          <section
            className="dot-grid rounded-xl border px-6 py-12 text-center"
            style={{ borderColor: 'var(--color-border-muted)' }}
          >
            <h2 className="title-font text-lg font-semibold" style={{ color: 'var(--color-text-primary)' }}>
              {t('desk:empty.title')}
            </h2>
            <p className="mx-auto mt-2 max-w-md text-sm leading-6" style={{ color: 'var(--color-text-secondary)' }}>
              {t('desk:empty.body')}
            </p>
            <div className="mx-auto mt-6 flex max-w-xl flex-col gap-2">
              {STARTERS.map((key) => (
                <button
                  key={key}
                  type="button"
                  onClick={() => void ask(t(`desk:starters.${key}`))}
                  className="flex items-center justify-between gap-3 rounded-lg border px-4 py-3 text-left text-sm transition-colors hover:bg-(--color-bg-hover)"
                  style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}
                >
                  {t(`desk:starters.${key}`)}
                  <ArrowRight aria-hidden="true" className="h-4 w-4 shrink-0" style={{ color: 'var(--color-text-tertiary)' }} />
                </button>
              ))}
            </div>
          </section>
        ) : (
          <p className="dot-grid rounded-xl border px-6 py-12 text-center text-sm" style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}>
            {t('desk:empty.closed')}
          </p>
        )}
      </main>
    </div>
  );
}
