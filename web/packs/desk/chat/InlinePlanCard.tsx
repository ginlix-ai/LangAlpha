import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { ArrowRight, Crosshair } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import { formatCalendarDay } from '@/lib/format';
import { decimalsOf } from '../components/numbers';
import { useDeskPrice } from '../hooks';
import { SetupRow } from '../components/SetupRow';
import type { PlanBlock } from './planBlock';

/** The plan as a card in the chat: its setups against the live price, and the way to the Desk. */
export function InlinePlanCard({ card }: { card: PlanBlock }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const navigate = useNavigate();
  const { plan } = card;
  const quote = useDeskPrice(plan.quote_symbol);
  const price = typeof quote?.price === 'number' ? quote.price : null;
  const decimals = decimalsOf(plan.setups.flatMap((s) => [s.entry_low, s.entry_high ?? s.entry_low, s.stop, ...s.targets]));
  return (
    <section
      className="my-3 rounded-xl border px-4 pt-3 sm:px-5"
      style={{ borderColor: 'var(--color-border-muted)', backgroundColor: 'var(--color-bg-card)' }}
    >
      <header className="flex flex-wrap items-center gap-x-3 gap-y-1">
        <Crosshair aria-hidden="true" className="h-4 w-4" style={{ color: 'var(--color-text-tertiary)' }} />
        <span className="title-font text-sm font-semibold" style={{ color: 'var(--color-text-primary)' }}>
          {plan.instrument}
        </span>
        <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {plan.valid_until
            ? t('desk:plan.meta', { venue: plan.venue, date: formatCalendarDay(plan.valid_until, locale) })
            : plan.venue}
        </span>
        <button
          type="button"
          onClick={() => navigate('/desk')}
          className="tap-target ml-auto inline-flex items-center gap-1 text-xs"
          style={{ color: 'var(--color-text-secondary)' }}
        >
          {t('desk:inline.openDesk')}
          <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
        </button>
      </header>
      {plan.headline ? (
        <p className="mt-1.5 text-sm" style={{ color: 'var(--color-text-secondary)' }}>
          {plan.headline}
        </p>
      ) : null}
      <ul className="divide-y" style={{ borderColor: 'var(--color-border-muted)' }}>
        {plan.setups.map((setup, i) => (
          <SetupRow key={i} setup={setup} index={i} price={price} reference={plan.reference_price} decimals={decimals} expired={false} />
        ))}
      </ul>
    </section>
  );
}
