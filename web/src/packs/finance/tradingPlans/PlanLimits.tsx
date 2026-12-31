import { AlertTriangle } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';
import { useDirectToolVendorLabel } from '@/pages/ChatAgent/components/mcp/useDirectToolVendor';
import { money } from '@/components/orders/format';
import { isShares, isWide, moneyEndsAt, planLimits, sellsAsk, type PlanLimit, type SizeTerms } from './planWords';
import type { PlanTerms } from './types';

export function usePlanLimits(terms: PlanTerms): PlanLimit[] {
  const { t } = useTranslation();
  const locale = useLocale();
  const vendorLabel = useDirectToolVendorLabel(terms.brokerage ?? '');
  return planLimits(terms, { t, locale, vendorLabel });
}

/** A limit's value, the ones left open underlined: what is not limited is the part to check. */
export function PlanLimitValue({ limit }: { limit: PlanLimit }) {
  if (!limit.open) return <>{limit.value}</>;
  return (
    <span className="underline decoration-(--color-warning) decoration-dotted underline-offset-4" data-open="">
      {limit.value}
    </span>
  );
}

/** Said where a plan's count can't be reached, or its sells can't go out: the limits alone read as what it allows. */
export function MoneyFirst({ terms, className }: { terms: SizeTerms; className?: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const end = moneyEndsAt(terms);
  const sells = sellsAsk(terms);
  if (!end && !sells) return null;
  return (
    <p className={cn('text-xs leading-relaxed text-(--color-warning)', className)} data-testid="plan-money-first">
      {!end ? t('tradingPlans:sellsAsk') : t(isShares(terms.asset_classes) ? 'tradingPlans:moneyFirst.shares' : 'tradingPlans:moneyFirst.units', {
        price: money(end.price, terms.currency, locale),
        quantity: String(end.units),
        count: end.units,
      })}
    </p>
  );
}

/** The plan's limits, one question a row, and a warning when none bounds its size. */
export function PlanLimits({ terms }: { terms: PlanTerms }) {
  const { t } = useTranslation();
  const limits = usePlanLimits(terms);
  return (
    <>
      <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-5 gap-y-1 text-[0.8125rem] leading-relaxed" data-testid="plan-limits">
        {limits.map((limit) => (
          <div key={limit.field} className="contents">
            <dt style={{ color: 'var(--color-text-tertiary)' }}>{limit.label}</dt>
            <dd className="[overflow-wrap:anywhere] tabular-nums" style={{ color: 'var(--color-text-primary)' }}>
              <PlanLimitValue limit={limit} />
              {limit.field === 'amount' && <MoneyFirst terms={terms} />}
            </dd>
          </div>
        ))}
      </dl>
      {isWide(terms) && (
        <p
          className="flex gap-1.5 pt-2 text-xs leading-relaxed"
          style={{ color: 'var(--color-warning)' }}
          data-testid="plan-wide"
        >
          <AlertTriangle className="mt-[3px] h-3.5 w-3.5 shrink-0" aria-hidden="true" />
          <span>{t(terms.mode === 'live' ? 'tradingPlans:wide.live' : 'tradingPlans:wide.paper')}</span>
        </p>
      )}
    </>
  );
}
