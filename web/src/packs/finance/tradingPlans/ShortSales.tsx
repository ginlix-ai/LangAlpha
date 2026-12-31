import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { money } from '@/components/orders/format';
import { CheckboxChoice } from '@/components/ui/choice';
import { useLocale } from '@/hooks/useLocale';
import { isShares, type SizeTerms } from './planWords';
import type { PlanMode } from './types';

/**
 * The user's own yes to short sales, beside what one can cost.
 *
 * A plan starts with them off whatever the agent asked for, since a short is
 * the one trade here that can lose more than the account put in.
 */
export function ShortSales({
  mode,
  terms,
  allowed,
  onChange,
}: {
  mode: PlanMode;
  terms: SizeTerms;
  allowed: boolean;
  onChange: (allowed: boolean) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const id = useId();
  return (
    <div className="rounded-md border border-(--color-border-default) px-3 py-2.5" data-testid="plan-short-sales">
      <CheckboxChoice
        checked={allowed}
        onCheckedChange={onChange}
        aria-labelledby={id}
        aria-describedby={`${id}-cost`}
        className="tap-target items-center gap-2 rounded text-[0.8125rem] font-medium text-(--color-text-primary)"
      >
        <span id={id}>{t('tradingPlans:short.allow')}</span>
      </CheckboxChoice>
      <p id={`${id}-cost`} className="mt-1 text-xs leading-relaxed text-(--color-text-secondary)">
        {mode === 'paper' ? t('tradingPlans:short.paper') : (
          <>
            {t('tradingPlans:short.live')}{' '}
            <span className="text-(--color-warning)">{cost()}</span>
          </>
        )}
      </p>
    </div>
  );

  function cost(): string {
    const { max_quantity: quantity, max_value: value, min_sell_price: price, currency } = terms;
    if (!quantity && !value) return t('tradingPlans:short.unlimited');
    if (!quantity || !price || !isShares(terms.asset_classes)) return t('tradingPlans:short.doubles');
    return t('tradingPlans:short.example', {
      quantity,
      count: Number(quantity),
      price: money(price, currency, locale),
      loss: money(String(Number(quantity) * Number(price)), currency, locale),
    });
  }
}
